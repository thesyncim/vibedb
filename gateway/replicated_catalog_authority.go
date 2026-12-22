package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	vibejson "github.com/thesyncim/vibejson"
)

var (
	ErrReplicatedCatalog          = errors.New("gateway: invalid replicated catalog authority")
	ErrReplicatedCatalogMissing   = errors.New("gateway: replicated catalog head is missing")
	ErrReplicatedCatalogConflict  = errors.New("gateway: replicated catalog compare-and-publish conflict")
	ErrReplicatedCatalogPending   = sqlStateError{code: "40003", msg: "gateway: replicated catalog publication remains outcome-unknown"}
	ErrReplicatedOperationMissing = errors.New("gateway: replicated operation record is missing")
)

const (
	// An operation row carries its immutable plan intent and at most one
	// kind-specific opaque field: a split's current remote-execution wave or
	// a move's bound snapshot base, each base64 in the canonical payload. The
	// document bound is derived from the intent and the wider of the two, so
	// a record whose fields are each admissible always fits; a bound chosen
	// beside them would strand an admitted operation at the first wave that,
	// with its intent, exceeds it.
	maxReplicatedOperationIntentBytes = 40 << 10
	// MaxReplicatedOperationExecutionBytes bounds one remote-execution wave.
	MaxReplicatedOperationExecutionBytes = 64 << 10
	// MaxReplicatedOperationMoveBaseBytes bounds a move's snapshot-base
	// evidence: one certificate digest and the replicated state it certifies.
	// It is below the execution bound, so it adds nothing to the row bound.
	MaxReplicatedOperationMoveBaseBytes = 4 << 10
	// replicatedOperationScalarBytes covers the envelope, identifier, member
	// names, the proof and intent digest, and every scalar at its widest.
	replicatedOperationScalarBytes = 1 << 10
	MaxReplicatedOperationBytes    = replicatedOperationScalarBytes +
		(maxReplicatedOperationIntentBytes+2)/3*4 +
		(max(MaxReplicatedOperationExecutionBytes, MaxReplicatedOperationMoveBaseBytes)+2)/3*4
	maxReplicatedOperations              = 64
	maxReplicatedOperationDirectoryBytes = 16 << 10
	maxReplicatedCatalogHeadWitnessBytes = 512
	maxReplicatedCatalogGenesisBytes     = 512
	// One catalog head remains one atomic relation value. The final /id
	// envelope—not merely its nested catalog payload—must fit the replicated
	// mutation grammar.
	maxReplicatedCatalogBytes = replication.MaxMutationValueBytes
)

type persistedCatalogHeadWitness struct {
	Generation uint64   `json:"generation"`
	HeadBytes  uint64   `json:"head_bytes"`
	HeadDigest [32]byte `json:"head_digest"`
}

type persistedCatalogGenesis struct {
	Generation uint64   `json:"generation"`
	HeadBytes  uint64   `json:"head_bytes"`
	HeadDigest [32]byte `json:"head_digest"`
}

type replicatedCatalogCut struct {
	head     []byte
	witness  []byte
	genesis  []byte
	snapshot *Snapshot
	cached   *certifiedCatalogRead
}

type certifiedCatalogRead struct {
	head             []byte
	genesis          []byte
	witness          []byte
	headDigest       [sha256.Size]byte
	snapshot         *Snapshot
	immutableGenesis *Snapshot
	tracker          *replicatedCatalogRouteSeedTracker
	receipt          ReplicatedCatalogSeedReceipt
	hasReceipt       bool
}

// ReplicatedCatalogSeedReceipt is an authority-bound proof that one exact
// catalog head was obtained through a linearizable RF3 read, validated against
// its head witness and immutable generation-one proof, and accepted by the
// grant-aware catalog holder. Its private fields deliberately prevent callers
// from turning an arbitrary Snapshot into durable route authority.
type ReplicatedCatalogSeedReceipt struct {
	authority  *ReplicatedCatalogAuthority
	snapshot   *Snapshot
	canonical  []byte
	headBytes  uint64
	headDigest [sha256.Size]byte
}

// Snapshot returns the immutable catalog image certified by this receipt.
func (receipt ReplicatedCatalogSeedReceipt) Snapshot() *Snapshot {
	return receipt.snapshot
}

// ReplicatedCatalogAuthority stores the catalog head and resumable controller
// records in the dedicated control-plane JSON relation served by its RF3 owner.
// The route is a bootstrap coordinate only; every head read is ReadIndex-fenced and
// every replacement is a raw length+SHA-256 compare inside replicated apply.
type ReplicatedCatalogAuthority struct {
	executor                           *ReplicatedExecutor
	route                              ReplicatedRoute
	relation                           replication.RelationID
	holder                             *CatalogHolder
	session                            *NativeSession
	authority                          serviceauthz.Authority
	mu                                 sync.Mutex
	scratch                            []byte
	pendingCatalog                     *Snapshot
	pendingExpected                    uint64
	pendingOwned                       bool
	pendingSplitParent                 replication.Digest
	pendingSplitEpoch                  uint64
	pendingGrant                       membershipgrant.Grant
	pendingReplacementSet              []membershipgrant.Grant
	pendingReplacementSetPostRemove    bool
	pendingPostRemoveReplicaSetVersion uint64
	issuerGrants                       *replicatedIssuerGrantCache
	gatewayParticipants                GatewayParticipantScanner
	routeSeed                          atomic.Pointer[replicatedCatalogRouteSeedTracker]
	readCache                          atomic.Pointer[certifiedCatalogRead]
	rollover                           ReplicatedCatalogSessionRollover
	rolloverMu                         sync.Mutex
}

// ReplicatedCatalogSessionRollover performs the only legal transition between
// two catalog session bindings. The callback must settle the old exact journal
// (including an outcome-unknown command), open a distinct exact-next journal,
// and return the new active session. Route-seed promotion happens only after
// this callback returns successfully.
type ReplicatedCatalogSessionRolloverResult struct {
	Session  *NativeSession
	Complete func() error
}

type ReplicatedCatalogSessionRollover func(
	context.Context, ReplicatedRoute, ReplicatedRoute, *Snapshot,
) (ReplicatedCatalogSessionRolloverResult, error)

type ReplicatedCatalogAuthorityOptions struct {
	Executor *ReplicatedExecutor
	Route    ReplicatedRoute
	Relation replication.RelationID
	Holder   *CatalogHolder
	// Session is the placement and relation proof for both reads and writes. It
	// must be active, bound to the reserved catalog/controlplane RF3 group, and
	// resolve logical mutations to Relation.
	Session *NativeSession
	// Authority is the exact topology principal forwarded on every probe, read,
	// proposal, and byte-identical retry. Callers cannot accidentally fall back
	// to an unclassified DataWrite request.
	Authority serviceauthz.Authority
	// SessionRollover is required for a live catalog route change. Without it,
	// a changed certified candidate remains staged and the caller receives
	// ErrReplicatedCatalogRouteRestartRequired rather than observing a seed or
	// journal binding out of sync.
	SessionRollover ReplicatedCatalogSessionRollover
	// GatewayParticipants is the authenticated live-session directory used by
	// safe-to-stop scans. Leaving it nil keeps gateway nodes conservatively
	// blocked; role bits are never accepted as retirement evidence.
	GatewayParticipants GatewayParticipantScanner
}

func NewReplicatedCatalogAuthority(options ReplicatedCatalogAuthorityOptions) (*ReplicatedCatalogAuthority, error) {
	if options.Executor == nil || !validReplicatedRoute(options.Route) ||
		options.Route.Distribution != ReplicatedCatalogDistribution ||
		options.Route.Shard != ReplicatedCatalogShard ||
		options.Relation == 0 || options.Relation > replication.MaxRelationID ||
		options.Holder == nil || !options.Authority.Valid() || options.Session == nil ||
		options.Session.executor != options.Executor ||
		options.Session.distribution != string(ReplicatedCatalogDistribution) ||
		options.Session.shard != string(ReplicatedCatalogShard) ||
		options.Session.phase != nativeSessionActive || options.Session.pending ||
		options.Session.bundle.maxMutations < 3 ||
		options.Session.proposalCapability != serviceauthz.CapabilityTopology ||
		!sameReplicatedCatalogRoute(options.Session.route, options.Route) ||
		nativeSessionBaseRelation(options.Session) != options.Relation {
		return nil, ErrReplicatedCatalog
	}
	route := options.Route
	route.Replicas = append([]ReplicatedEndpoint(nil), route.Replicas...)
	options.Session.catalogControl = true
	options.Session.catalogHolder = options.Holder
	return &ReplicatedCatalogAuthority{
		executor: options.Executor, route: route, relation: options.Relation,
		holder: options.Holder, session: options.Session,
		authority:           options.Authority,
		gatewayParticipants: options.GatewayParticipants,
		rollover:            options.SessionRollover,
		scratch:             make([]byte, 0, 4<<10),
		issuerGrants:        newReplicatedIssuerGrantCache(MaxCachedReplicatedIssuerGrants),
	}, nil
}

func (authority *ReplicatedCatalogAuthority) authorizedContext(
	ctx context.Context,
) (context.Context, error) {
	if authority == nil || ctx == nil || !authority.authority.Valid() {
		return nil, ErrReplicatedCatalog
	}
	if tracker := authority.routeSeed.Load(); tracker != nil && tracker.terminal.Load() {
		return nil, ErrReplicatedCatalogRouteRestartRequired
	}
	bound, err := serviceauthz.WithAuthority(ctx, authority.authority)
	return bound, err
}

// requireRouteSeedServingLocked closes the authorization-to-session race. All
// durable session mutators call authorizedContext before waiting on authority.mu
// and must recheck after acquiring it: a certified route change may seal the
// authority while they wait, and CompleteQuiescedHandoff uses the same mutex to
// retire and destroy the old binding.
func (authority *ReplicatedCatalogAuthority) requireRouteSeedServingLocked() error {
	if authority == nil {
		return ErrReplicatedCatalog
	}
	if tracker := authority.routeSeed.Load(); tracker != nil && tracker.terminal.Load() {
		return ErrReplicatedCatalogRouteRestartRequired
	}
	return nil
}

func nativeSessionBaseRelation(session *NativeSession) replication.RelationID {
	if session == nil {
		return 0
	}
	return nativeResolverBaseRelation(session.resolver)
}

func nativeResolverBaseRelation(resolver BundleResolver) replication.RelationID {
	switch resolver := resolver.(type) {
	case BaseRelationResolver:
		return resolver.Relation
	case *BaseRelationResolver:
		if resolver != nil {
			return resolver.Relation
		}
	case ExactRelationResolver:
		return resolver.Base
	case *ExactRelationResolver:
		if resolver != nil {
			return resolver.Base
		}
	}
	return 0
}

func sameReplicatedCatalogRoute(left, right ReplicatedRoute) bool {
	if left.Distribution != right.Distribution || left.Shard != right.Shard ||
		left.Group != right.Group ||
		left.AllocationGeneration != right.AllocationGeneration ||
		left.Command != right.Command || left.RangeIdentity != right.RangeIdentity ||
		left.LineageDigest != right.LineageDigest ||
		left.ForwardingRuleDigest != right.ForwardingRuleDigest ||
		len(left.Replicas) != len(right.Replicas) {
		return false
	}
	for index := range left.Replicas {
		if left.Replicas[index] != right.Replicas[index] {
			return false
		}
	}
	return true
}

func (authority *ReplicatedCatalogAuthority) readRaw(
	ctx context.Context, key []byte, maximum uint32,
) (ReplicatedPointResult, error) {
	if authority == nil || ctx == nil || len(key) == 0 || maximum == 0 ||
		maximum > uint32(maxReplicatedCatalogBytes) {
		return ReplicatedPointResult{}, ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return ReplicatedPointResult{}, err
	}
	var result ReplicatedPointResult
	for attempt := 0; ; attempt++ {
		// Membership may advance again after discovery but before ReadIndex.
		// Retry only the read, with a fresh fully authenticated placement cut.
		// Discovery still fails closed on unrelated authority or identity changes.
		var snapshot *Snapshot
		if authority.holder != nil {
			snapshot = authority.holder.Current()
		}
		// During startup the holder is intentionally empty: the first
		// authoritative read happens before the attested route seed can be
		// published into it. Keep the route-seed snapshot's authenticated
		// enrolled target available for that discovery sweep. Once a live
		// snapshot is installed, it remains the source of placement truth.
		if snapshot == nil && authority.session != nil {
			snapshot = authority.session.catalogBootstrap
		}
		route, discoverErr := authority.executor.catalogOperationalRoute(ctx, authority.route, snapshot)
		if discoverErr != nil {
			return ReplicatedPointResult{}, discoverErr
		}
		result, err = authority.executor.ReadTopologyPoint(ctx, route, ReplicatedPointRead{
			Relation: authority.relation, Key: key, MinimumApplied: 1,
			// Reserve the complete frozen relation bound, then enforce the
			// individual catalog row's smaller bound below.
			MaxValueBytes: uint32(maxReplicatedCatalogBytes), Linearizable: true,
		})
		if err == nil || attempt+1 >= authority.executor.maxAttempts || errors.Is(err, ErrReplicatedUnauthorized) ||
			!errors.Is(err, raftservice.ErrServingFence) && !errors.Is(err, ErrReplicatedLeader) &&
				!isReplicatedReadOverload(err) {
			break
		}
		if waitErr := waitReplicatedFailoverRetry(ctx, attempt); waitErr != nil {
			return ReplicatedPointResult{}, errors.Join(err, waitErr)
		}
	}
	if err != nil || !result.Found {
		return result, err
	}
	if len(result.Value) > int(maximum) {
		return ReplicatedPointResult{}, ErrReplicatedCatalog
	}
	return result, nil
}

// Read fetches the authoritative RF3 catalog head and validates the complete
// routing/index/lineage image before publishing it to the lock-free holder.
func (authority *ReplicatedCatalogAuthority) Read(ctx context.Context) (*Snapshot, error) {
	if authority != nil {
		if tracker := authority.routeSeed.Load(); tracker != nil {
			receipt, err := authority.readAttested(ctx, tracker.immutable)
			if err != nil {
				return nil, err
			}
			return receipt.Snapshot(), nil
		}
	}
	cut, err := authority.readCatalogCut(ctx)
	if err != nil {
		return nil, err
	}
	if cached := cut.cached; cached != nil && authority.holder != nil &&
		authority.holder.Current() == cached.snapshot {
		return cached.snapshot, nil
	}
	installed, err := authority.publishReadCatalogCut(ctx, cut.snapshot, cut.head)
	if err != nil {
		return nil, err
	}
	if installed != nil && installed.Generation() == cut.snapshot.Generation() &&
		len(cut.genesis) > 0 && len(cut.witness) > 0 {
		headCopy := bytes.Clone(cut.head)
		genesisCopy := bytes.Clone(cut.genesis)
		witnessCopy := bytes.Clone(cut.witness)
		authority.readCache.Store(&certifiedCatalogRead{
			head: headCopy, genesis: genesisCopy, witness: witnessCopy,
			headDigest: sha256.Sum256(headCopy), snapshot: installed,
		})
	}
	return installed, nil
}

// Separate linearizable point reads can straddle an atomic catalog update.
// Retry only when a fresh head proves forward progress; a stable head with a
// missing or malformed witness remains a hard conflict, not a bootstrap retry.
var errCatalogReadAdvanced = errors.New("gateway: catalog advanced during certified read")

func (authority *ReplicatedCatalogAuthority) readCatalogCut(ctx context.Context) (replicatedCatalogCut, error) {
	for attempt := 0; ; attempt++ {
		cut, err := authority.readCatalogCutOnce(ctx)
		if !errors.Is(err, errCatalogReadAdvanced) {
			return cut, err
		}
		if authority == nil || authority.executor == nil || attempt+1 >= authority.executor.maxAttempts {
			return replicatedCatalogCut{}, ErrReplicatedCatalogConflict
		}
	}
}

func (authority *ReplicatedCatalogAuthority) readCatalogTriple(ctx context.Context) (
	head, genesis, witness ReplicatedPointResult,
	headErr, genesisErr, witnessErr error,
) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		genesis, genesisErr = authority.readRaw(
			ctx, replicatedCatalogGenesisKey, uint32(maxReplicatedCatalogGenesisBytes),
		)
	}()
	go func() {
		defer wg.Done()
		witness, witnessErr = authority.readRaw(
			ctx, replicatedCatalogHeadWitnessKey, uint32(maxReplicatedCatalogBytes),
		)
	}()
	head, headErr = authority.readRaw(
		ctx, replicatedCatalogHeadKey, uint32(maxReplicatedCatalogBytes),
	)
	wg.Wait()
	return head, genesis, witness, headErr, genesisErr, witnessErr
}

func (authority *ReplicatedCatalogAuthority) readCatalogCutOnce(ctx context.Context) (replicatedCatalogCut, error) {
	result, genesisResult, witnessResult, err, genesisErr, witnessErr := authority.readCatalogTriple(ctx)
	if err != nil {
		return replicatedCatalogCut{}, err
	}
	if result.Found && genesisErr == nil && genesisResult.Found && witnessErr == nil && witnessResult.Found {
		if cached := authority.readCache.Load(); cached != nil &&
			bytes.Equal(result.Value, cached.head) &&
			bytes.Equal(genesisResult.Value, cached.genesis) &&
			bytes.Equal(witnessResult.Value, cached.witness) {
			return replicatedCatalogCut{
				head: cached.head, witness: cached.witness,
				genesis: cached.genesis, snapshot: cached.snapshot,
				cached: cached,
			}, nil
		}
	}
	if !result.Found {
		if genesisErr != nil {
			return replicatedCatalogCut{}, genesisErr
		}
		if !genesisResult.Found {
			if witnessErr != nil {
				return replicatedCatalogCut{}, witnessErr
			}
			if !witnessResult.Found {
				return replicatedCatalogCut{}, ErrReplicatedCatalogMissing
			}
		}
		// A concurrent atomic genesis publication can linearize between the
		// first head read and either following proof read. Re-read the head once;
		// a still missing head beside an immutable genesis proof or witness is
		// durable corruption, never authorization to recreate generation one.
		result, err = authority.readRaw(
			ctx, replicatedCatalogHeadKey, uint32(maxReplicatedCatalogBytes),
		)
		if err != nil {
			return replicatedCatalogCut{}, err
		}
		if !result.Found {
			return replicatedCatalogCut{}, ErrReplicatedCatalogConflict
		}
		// If genesis or witness linearized before the atomic genesis
		// publication while head now sees it, refresh any missing proof so it
		// linearizes after the observed head.
		if !genesisResult.Found || genesisErr != nil {
			genesisResult, genesisErr = authority.readRaw(
				ctx, replicatedCatalogGenesisKey, uint32(maxReplicatedCatalogGenesisBytes),
			)
		}
		if !witnessResult.Found || witnessErr != nil {
			witnessResult, witnessErr = authority.readRaw(
				ctx, replicatedCatalogHeadWitnessKey, uint32(maxReplicatedCatalogBytes),
			)
		}
	}
	payload, err := openTypedControlPlaneDocument(result.Value,
		replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes)
	if err != nil {
		return replicatedCatalogCut{}, err
	}
	snapshot, err := OpenSnapshotDocument(payload)
	if err != nil {
		return replicatedCatalogCut{}, err
	}
	// Parallel reads can observe head after an atomic genesis publication while
	// genesis linearized just before it. Re-read genesis once after head before
	// declaring a missing-genesis conflict.
	if genesisErr == nil && !genesisResult.Found {
		genesisResult, genesisErr = authority.readRaw(
			ctx, replicatedCatalogGenesisKey, uint32(maxReplicatedCatalogGenesisBytes),
		)
	}
	if genesisErr != nil || !genesisResult.Found {
		return replicatedCatalogCut{}, errors.Join(genesisErr, ErrReplicatedCatalogConflict)
	}
	var genesisHead []byte
	if snapshot.Generation() == 1 {
		genesisHead = result.Value
	}
	if validateReplicatedCatalogGenesis(genesisResult.Value, genesisHead) != nil {
		return replicatedCatalogCut{}, ErrReplicatedCatalogConflict
	}
	if witnessErr != nil {
		return replicatedCatalogCut{}, witnessErr
	}
	if !witnessResult.Found || len(witnessResult.Value) > maxReplicatedCatalogHeadWitnessBytes ||
		validateReplicatedCatalogHeadWitness(witnessResult.Value, snapshot.Generation(), result.Value) != nil {
		// Parallel reads can observe witness from the generation just before
		// head. Re-read witness once so it linearizes after head before
		// checking whether head has advanced further or is corrupt.
		witnessResult, witnessErr = authority.readRaw(
			ctx, replicatedCatalogHeadWitnessKey, uint32(maxReplicatedCatalogBytes),
		)
		if witnessErr != nil {
			return replicatedCatalogCut{}, witnessErr
		}
		if !witnessResult.Found || len(witnessResult.Value) > maxReplicatedCatalogHeadWitnessBytes ||
			validateReplicatedCatalogHeadWitness(witnessResult.Value, snapshot.Generation(), result.Value) != nil {
			latest, readErr := authority.readRaw(ctx, replicatedCatalogHeadKey, uint32(maxReplicatedCatalogBytes))
			if readErr != nil {
				return replicatedCatalogCut{}, readErr
			}
			if latest.Found && !bytes.Equal(latest.Value, result.Value) {
				payload, openErr := openTypedControlPlaneDocument(latest.Value,
					replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes)
				if openErr == nil {
					advanced, decodeErr := OpenSnapshotDocument(payload)
					if decodeErr == nil && advanced.Generation() > snapshot.Generation() {
						return replicatedCatalogCut{}, errCatalogReadAdvanced
					}
				}
			}
			return replicatedCatalogCut{}, ErrReplicatedCatalogConflict
		}
	}
	return replicatedCatalogCut{
		head: result.Value, witness: witnessResult.Value,
		genesis: genesisResult.Value, snapshot: snapshot,
	}, nil
}

// ReadAttested performs one certified catalog read and binds its exact head to
// the immutable generation-one bootstrap image. The returned sealed receipt is
// the only authority accepted by StageReplicatedCatalogRouteSeedAfter.
func (authority *ReplicatedCatalogAuthority) ReadAttested(
	ctx context.Context,
	immutableGenesis *Snapshot,
) (ReplicatedCatalogSeedReceipt, error) {
	if authority != nil {
		if tracker := authority.routeSeed.Load(); tracker != nil && tracker.immutable != immutableGenesis {
			equal, compareErr := equalCatalogSnapshots(tracker.immutable, immutableGenesis)
			if compareErr != nil || !equal {
				return ReplicatedCatalogSeedReceipt{}, errors.Join(
					compareErr, ErrReplicatedCatalogConflict,
				)
			}
		}
	}
	return authority.readAttested(ctx, immutableGenesis)
}

func (authority *ReplicatedCatalogAuthority) readAttested(
	ctx context.Context,
	immutableGenesis *Snapshot,
) (ReplicatedCatalogSeedReceipt, error) {
	if authority == nil || ctx == nil || immutableGenesis == nil ||
		immutableGenesis.Generation() != 1 {
		return ReplicatedCatalogSeedReceipt{}, ErrReplicatedCatalog
	}
	cut, err := authority.readCatalogCut(ctx)
	if err != nil {
		return ReplicatedCatalogSeedReceipt{}, err
	}
	tracker := authority.routeSeed.Load()
	if cached := cut.cached; cached != nil && cached.hasReceipt &&
		cached.immutableGenesis == immutableGenesis &&
		cached.tracker == tracker &&
		authority.holder != nil && authority.holder.Current() == cached.snapshot &&
		(tracker == nil || tracker.isCurrent(cached.snapshot)) {
		return cached.receipt, nil
	}
	genesisHead, err := appendReplicatedCatalogDocument(
		nil, immutableGenesis, maxReplicatedCatalogBytes,
	)
	if err != nil || validateReplicatedCatalogGenesis(cut.genesis, genesisHead) != nil {
		return ReplicatedCatalogSeedReceipt{}, errors.Join(err, ErrReplicatedCatalogConflict)
	}
	snapshot, publish, err := authority.prepareReadCatalogCut(ctx, cut.snapshot, cut.head)
	if err != nil {
		return ReplicatedCatalogSeedReceipt{}, err
	}
	canonical, err := AppendSnapshotDocument(nil, snapshot)
	if err != nil {
		return ReplicatedCatalogSeedReceipt{}, err
	}
	headDigest := sha256.Sum256(cut.head)
	receipt := ReplicatedCatalogSeedReceipt{
		authority: authority, snapshot: snapshot, canonical: canonical,
		headBytes: uint64(len(cut.head)), headDigest: headDigest,
	}
	if tracker != nil {
		authority.mu.Lock()
		err = authority.observeCatalogReceiptLocked(ctx, receipt)
		authority.mu.Unlock()
		if err != nil {
			return ReplicatedCatalogSeedReceipt{}, err
		}
	}
	if err = publish(); err != nil {
		return ReplicatedCatalogSeedReceipt{}, err
	}
	if tracker == nil || tracker.isCurrent(snapshot) {
		headCopy := bytes.Clone(cut.head)
		genesisCopy := bytes.Clone(cut.genesis)
		witnessCopy := bytes.Clone(cut.witness)
		authority.readCache.Store(&certifiedCatalogRead{
			head: headCopy, genesis: genesisCopy, witness: witnessCopy,
			headDigest: headDigest, snapshot: snapshot,
			immutableGenesis: immutableGenesis, tracker: tracker,
			receipt: receipt, hasReceipt: true,
		})
	}
	// The holder can advance again while this read publishes. Keep the exact
	// certified snapshot paired with this receipt's canonical bytes and witness.
	return receipt, nil
}

func (authority *ReplicatedCatalogAuthority) publishReadCatalogCut(
	ctx context.Context, snapshot *Snapshot, raw []byte,
) (*Snapshot, error) {
	_, publish, err := authority.prepareReadCatalogCut(ctx, snapshot, raw)
	if err != nil {
		return nil, err
	}
	if err = publish(); err != nil {
		return nil, err
	}
	return authority.holder.Current(), nil
}

func appendReplicatedCatalogHeadWitness(dst []byte, generation uint64, head []byte) ([]byte, error) {
	if generation == 0 || len(head) == 0 || len(head) > maxReplicatedCatalogBytes {
		return dst, ErrReplicatedCatalog
	}
	persisted := persistedCatalogHeadWitness{Generation: generation,
		HeadBytes: uint64(len(head)), HeadDigest: sha256.Sum256(head)}
	payload, err := vibejson.Marshal(&persisted)
	if err != nil {
		return dst, err
	}
	return appendControlPlaneDocument(dst, replicatedCatalogHeadWitnessDocumentID[:], payload,
		maxReplicatedCatalogHeadWitnessBytes)
}

func validateReplicatedCatalogHeadWitness(raw []byte, generation uint64, head []byte) error {
	payload, err := openTypedControlPlaneDocument(raw,
		replicatedCatalogHeadWitnessDocumentID[:], maxReplicatedCatalogHeadWitnessBytes)
	if err != nil {
		return err
	}
	var persisted persistedCatalogHeadWitness
	if err = vibejson.Unmarshal(payload, &persisted); err != nil || persisted.Generation != generation ||
		persisted.HeadBytes != uint64(len(head)) || persisted.HeadDigest != sha256.Sum256(head) {
		return errors.Join(err, ErrReplicatedCatalog)
	}
	canonical, err := appendReplicatedCatalogHeadWitness(nil, generation, head)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.Join(err, ErrReplicatedCatalog)
	}
	return nil
}

func appendReplicatedCatalogGenesis(dst, head []byte) ([]byte, error) {
	if len(head) == 0 || len(head) > maxReplicatedCatalogBytes {
		return dst, ErrReplicatedCatalog
	}
	persisted := persistedCatalogGenesis{
		Generation: 1, HeadBytes: uint64(len(head)), HeadDigest: sha256.Sum256(head),
	}
	payload, err := vibejson.Marshal(&persisted)
	if err != nil {
		return dst, err
	}
	return appendControlPlaneDocument(
		dst, replicatedCatalogGenesisDocumentID[:], payload,
		maxReplicatedCatalogGenesisBytes,
	)
}

func validateReplicatedCatalogGenesis(raw, initialHead []byte) error {
	payload, err := openTypedControlPlaneDocument(
		raw, replicatedCatalogGenesisDocumentID[:], maxReplicatedCatalogGenesisBytes,
	)
	if err != nil {
		return err
	}
	var persisted persistedCatalogGenesis
	if err = vibejson.Unmarshal(payload, &persisted); err != nil ||
		persisted.Generation != 1 || persisted.HeadBytes == 0 ||
		persisted.HeadBytes > maxReplicatedCatalogBytes ||
		persisted.HeadDigest == ([sha256.Size]byte{}) {
		return errors.Join(err, ErrReplicatedCatalog)
	}
	canonicalPayload, err := vibejson.Marshal(&persisted)
	if err != nil {
		return err
	}
	canonical, err := appendControlPlaneDocument(
		nil, replicatedCatalogGenesisDocumentID[:], canonicalPayload,
		maxReplicatedCatalogGenesisBytes,
	)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.Join(err, ErrReplicatedCatalog)
	}
	if initialHead != nil && (persisted.HeadBytes != uint64(len(initialHead)) ||
		persisted.HeadDigest != sha256.Sum256(initialHead)) {
		return ErrReplicatedCatalogConflict
	}
	return nil
}

// AttestGenesis proves that candidate is the immutable generation-one catalog
// committed atomically with the replicated head and witness. It remains valid
// after the mutable head advances and introduces no node-local bootstrap bit.
func (authority *ReplicatedCatalogAuthority) AttestGenesis(
	ctx context.Context, candidate *Snapshot,
) error {
	if authority == nil || ctx == nil || candidate == nil || candidate.Generation() != 1 {
		return ErrReplicatedCatalog
	}
	head, err := appendReplicatedCatalogDocument(nil, candidate, maxReplicatedCatalogBytes)
	if err != nil {
		return err
	}
	result, err := authority.readRaw(
		ctx, replicatedCatalogGenesisKey, uint32(maxReplicatedCatalogGenesisBytes),
	)
	if err != nil || !result.Found {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	if err = validateReplicatedCatalogGenesis(result.Value, head); err != nil {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	return nil
}

// Refresh implements the shipped gateway RefreshFunc using a linearizable RF3
// point read instead of the static file authority.
func (authority *ReplicatedCatalogAuthority) Refresh(ctx context.Context, staleGeneration uint64) (*Snapshot, error) {
	snapshot, err := authority.Read(ctx)
	if err != nil {
		return nil, err
	}
	if snapshot.Generation() <= staleGeneration {
		return nil, ErrStaleGeneration
	}
	return snapshot, nil
}

// AuthorizeRetainedPrune converts a linearizable catalog-Raft read into the
// existing sealed post-drain cleanup capability. The RF3 read is the durable
// publication receipt: no local catalog file or second topology authority is
// introduced. CatalogHolder performs the final current-generation and local
// lease-drain checks atomically.
func (authority *ReplicatedCatalogAuthority) AuthorizeRetainedPrune(
	ctx context.Context,
	distributionName distribution.DistributionName,
	operation [sha256.Size]byte,
	certificate [sha256.Size]byte,
) (RetainedPruneAuthority, error) {
	if authority == nil || authority.holder == nil || ctx == nil {
		return nil, ErrReplicatedCatalog
	}
	snapshot, err := authority.Read(ctx)
	if err != nil {
		return nil, err
	}
	return authority.holder.AuthorizeRetainedPrune(
		DurableCatalogPublication{snapshot: snapshot, generation: snapshot.Generation()},
		distributionName, operation, certificate,
	)
}

// Publish conditionally replaces exactly expectedGeneration. Unknown outcomes
// retain byte-identical command bytes in Session; RetryPending must settle that
// command before another publication is constructed.
func (authority *ReplicatedCatalogAuthority) Publish(
	ctx context.Context, expectedGeneration uint64, next *Snapshot,
) error {
	return authority.publishCatalogHead(ctx, expectedGeneration, next, nil, nil)
}

func (authority *ReplicatedCatalogAuthority) publishCatalogHead(ctx context.Context, expectedGeneration uint64, next, splitBase *Snapshot, split *RequestLedgerSplit) error {
	return authority.publishCatalogHeadWith(ctx, expectedGeneration, next, splitBase, split)
}

// splitBase is supplied only by PublishRequestLedgerSplit, which constructs
// the entire next snapshot from that exact certified predecessor.
// publishCatalogHeadWith also applies extra in the same replicated batch as
// the head, so a document the head references commits with it.
func (authority *ReplicatedCatalogAuthority) publishCatalogHeadWith(ctx context.Context, expectedGeneration uint64, next, splitBase *Snapshot, split *RequestLedgerSplit, extra ...NativeMutation) error {
	if (splitBase == nil) != (split == nil) {
		return ErrReplicatedCatalog
	}
	if authority == nil || authority.session == nil || ctx == nil || next == nil {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	var currentResult, currentWitness, genesisResult ReplicatedPointResult
	if expectedGeneration == 0 {
		currentResult, err = authority.readRaw(
			ctx, replicatedCatalogHeadKey, uint32(maxReplicatedCatalogBytes),
		)
		if err != nil {
			return err
		}
		currentWitness, err = authority.readRaw(
			ctx, replicatedCatalogHeadWitnessKey, uint32(maxReplicatedCatalogBytes),
		)
		if err != nil {
			return err
		}
		genesisResult, err = authority.readRaw(
			ctx, replicatedCatalogGenesisKey, uint32(maxReplicatedCatalogGenesisBytes),
		)
		if err != nil {
			return err
		}
	} else {
		var headErr, genesisErr, witnessErr error
		currentResult, genesisResult, currentWitness, headErr, genesisErr, witnessErr = authority.readCatalogTriple(ctx)
		if headErr != nil {
			return headErr
		}
		if witnessErr != nil {
			return witnessErr
		}
		if genesisErr != nil {
			return genesisErr
		}
	}
	if (next.extensions == nil || next.rbac == nil || next.propertyGraphs == nil || next.objects == nil) && currentResult.Found {
		// A snapshot assembled from parts (a table, index, or topology
		// step) keeps the extension set, role catalog, and property graph set
		// of the head it replaces.
		payload, openErr := openTypedControlPlaneDocument(
			currentResult.Value, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes,
		)
		if openErr != nil {
			return openErr
		}
		head, openErr := OpenSnapshotDocument(payload)
		if openErr != nil {
			return openErr
		}
		next = inheritCatalogDocuments(head, next)
	}
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedCatalogDocument(
		authority.scratch, next, maxReplicatedCatalogBytes,
	)
	if err != nil {
		return err
	}
	nextWitness, err := appendReplicatedCatalogHeadWitness(nil, next.Generation(), authority.scratch)
	if err != nil {
		return err
	}
	mutations := make([]NativeMutation, 0, 3+len(extra))
	var native NativeResult
	if !currentResult.Found {
		if expectedGeneration != 0 {
			return ErrCatalogGenerationMismatch
		}
		if currentWitness.Found || genesisResult.Found {
			return ErrReplicatedCatalogConflict
		}
		if next.Generation() != 1 {
			return ErrCatalogGenerationMismatch
		}
		genesis, genesisErr := appendReplicatedCatalogGenesis(nil, authority.scratch)
		if genesisErr != nil {
			return genesisErr
		}
		mutations = append(mutations,
			NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
				Key: replicatedCatalogGenesisKey, Value: genesis},
			NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
				Key: replicatedCatalogHeadKey, Value: authority.scratch},
			NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
				Key: replicatedCatalogHeadWitnessKey, Value: nextWitness},
		)
	} else {
		currentPayload, openErr := openTypedControlPlaneDocument(
			currentResult.Value, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes,
		)
		if openErr != nil {
			return openErr
		}
		current, openErr := OpenSnapshotDocument(currentPayload)
		if openErr != nil {
			return openErr
		}
		var genesisHead []byte
		if current.Generation() == 1 {
			genesisHead = currentResult.Value
		}
		if expectedGeneration > 0 && !genesisResult.Found {
			// Parallel reads can observe head after an atomic genesis
			// publication while genesis linearized just before it. Re-read
			// genesis once after head before declaring a conflict.
			genesisResult, err = authority.readRaw(
				ctx, replicatedCatalogGenesisKey, uint32(maxReplicatedCatalogGenesisBytes),
			)
			if err != nil {
				return err
			}
		}
		if !genesisResult.Found ||
			validateReplicatedCatalogGenesis(genesisResult.Value, genesisHead) != nil {
			return ErrReplicatedCatalogConflict
		}
		if current.Generation() != expectedGeneration || next.Generation() <= expectedGeneration {
			return ErrCatalogGenerationMismatch
		}
		state, stateErr := initialCatalogState(current)
		if stateErr != nil {
			return stateErr
		}
		if splitBase != nil {
			if equal, err := equalCatalogSnapshots(current, splitBase); err != nil || !equal {
				return errors.Join(err, ErrReplicatedCatalogConflict)
			}
		} else if _, stateErr = advanceCatalogState(state, next); stateErr != nil {
			return stateErr
		}
		if !currentWitness.Found || validateReplicatedCatalogHeadWitness(
			currentWitness.Value, current.Generation(), currentResult.Value,
		) != nil {
			if expectedGeneration > 0 {
				// Parallel reads can observe witness from the generation just
				// before head. Re-read witness once so it linearizes after
				// head before declaring a conflict.
				currentWitness, err = authority.readRaw(
					ctx, replicatedCatalogHeadWitnessKey, uint32(maxReplicatedCatalogBytes),
				)
				if err != nil {
					return err
				}
			}
			if !currentWitness.Found || validateReplicatedCatalogHeadWitness(
				currentWitness.Value, current.Generation(), currentResult.Value,
			) != nil {
				return ErrReplicatedCatalogConflict
			}
		}
		headDigest, witnessDigest := sha256.Sum256(currentResult.Value), sha256.Sum256(currentWitness.Value)
		mutations = append(mutations,
			NativeMutation{Kind: replication.MutationPutDigestEqual,
				Key: replicatedCatalogHeadKey, Value: authority.scratch,
				ExpectedValueLength: uint64(len(currentResult.Value)),
				ExpectedValueDigest: replication.Digest(headDigest)},
			NativeMutation{Kind: replication.MutationPutDigestEqual,
				Key: replicatedCatalogHeadWitnessKey, Value: nextWitness,
				ExpectedValueLength: uint64(len(currentWitness.Value)),
				ExpectedValueDigest: replication.Digest(witnessDigest)},
		)
	}
	mutations = append(mutations, extra...)
	native, err = authority.session.MutateBatch(ctx, mutations)
	if err != nil {
		if errors.Is(err, ErrNativeCommandPending) || authority.session.Status().Pending {
			authority.pendingOwned = splitBase != nil
			if split != nil {
				authority.pendingSplitParent, authority.pendingSplitEpoch = split.Parent, split.Epoch
			}
			authority.pendingCatalog, authority.pendingExpected = next, expectedGeneration
			authority.pendingGrant = membershipgrant.Grant{}
			authority.pendingPostRemoveReplicaSetVersion = 0
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if native.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if native.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	// The RF3 head is already committed. Persist or stage its certified local
	// reachability coordinate before making the head visible to any in-process
	// consumer. A binding-changing route closes ShutdownRequired and leaves the
	// holder on the old cut until the process is fully quiesced.
	if err = authority.observePublishedCatalog(ctx, next); err != nil {
		return err
	}
	if splitBase != nil {
		_, err = authority.publishReadCatalogCut(ctx, next, authority.scratch)
		return err
	}
	return authority.publishCommittedCatalogAfter(expectedGeneration, next)
}

func (authority *ReplicatedCatalogAuthority) publishCommittedCatalogAfter(
	expectedGeneration uint64, next *Snapshot,
) error {
	err := authority.holder.PublishAfter(expectedGeneration, next)
	if err == nil || !errors.Is(err, ErrCatalogGenerationMismatch) {
		return err
	}
	current := authority.holder.Current()
	if current == nil || next == nil || current.Generation() != next.Generation() {
		return err
	}
	equal, compareErr := equalCatalogSnapshots(current, next)
	if compareErr != nil {
		return errors.Join(err, compareErr)
	}
	if equal {
		return nil
	}
	return err
}

// RetryPending resends only the session-owned byte-identical command after an
// outcome-unknown publication or operation update.
func (authority *ReplicatedCatalogAuthority) RetryPending(ctx context.Context) error {
	return authority.retryCatalogPending(ctx, nil)
}

func (authority *ReplicatedCatalogAuthority) retryCatalogPending(ctx context.Context, split *RequestLedgerSplit) error {
	if authority == nil || authority.session == nil || ctx == nil {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if !authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	// Match and replay under the same lock. Another operation can acquire the
	// shared session between observing a lost reply and asking to retry it.
	if split != nil && !authority.pendingSplitMatches(split) {
		return ErrReplicatedCatalogPending
	}
	result, err := authority.session.RetryPending(ctx)
	if err != nil {
		return errors.Join(ErrReplicatedCatalogPending, err)
	}
	authority.pendingSplitParent, authority.pendingSplitEpoch = replication.Digest{}, 0
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		authority.pendingCatalog = nil
		authority.pendingReplacementSet = nil
		authority.pendingReplacementSetPostRemove = false
		authority.pendingExpected = 0
		authority.pendingOwned = false
		authority.pendingGrant = membershipgrant.Grant{}
		authority.pendingPostRemoveReplicaSetVersion = 0
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		authority.pendingCatalog = nil
		authority.pendingReplacementSet = nil
		authority.pendingReplacementSetPostRemove = false
		authority.pendingExpected = 0
		authority.pendingOwned = false
		authority.pendingGrant = membershipgrant.Grant{}
		authority.pendingPostRemoveReplicaSetVersion = 0
		return ErrReplicatedCatalog
	}
	if authority.pendingCatalog != nil {
		published := authority.pendingCatalog
		owned := authority.pendingOwned
		expected := authority.pendingExpected
		grant := authority.pendingGrant
		set, setPostRemove := authority.pendingReplacementSet, authority.pendingReplacementSetPostRemove
		postRemoveReplicaSetVersion := authority.pendingPostRemoveReplicaSetVersion
		// RetryPending has now settled the durable command. Clear the local
		// retry witness even when route-seed durability seals this authority;
		// CompleteQuiescedHandoff must be able to retire a non-pending session.
		authority.pendingCatalog = nil
		authority.pendingReplacementSet = nil
		authority.pendingReplacementSetPostRemove = false
		authority.pendingExpected = 0
		authority.pendingOwned = false
		authority.pendingGrant = membershipgrant.Grant{}
		authority.pendingPostRemoveReplicaSetVersion = 0
		if err = authority.observePublishedCatalog(ctx, published); err != nil {
			return err
		}
		if owned {
			raw, encodeErr := appendReplicatedCatalogDocument(nil, published, maxReplicatedCatalogBytes)
			if encodeErr != nil {
				return encodeErr
			}
			_, err = authority.publishReadCatalogCut(ctx, published, raw)
		} else if len(set) != 0 {
			err = authority.holder.publishReplicaReplacementSetAfter(expected, published, set, setPostRemove)
		} else if postRemoveReplicaSetVersion != 0 && grant.Valid() {
			err = authority.holder.publishReplicaReplacementPostRemoveAfter(
				expected, published, grant, postRemoveReplicaSetVersion,
			)
		} else if grant.Valid() {
			err = authority.holder.publishReplicaReplacementAfter(
				expected, published, grant,
			)
		} else {
			err = authority.publishCommittedCatalogAfter(expected, published)
		}
		return err
	}
	return nil
}

type ReplicatedOperationKind uint8
type ReplicatedOperationState uint8

const (
	ReplicatedOperationSplit ReplicatedOperationKind = iota + 1
	ReplicatedOperationMove
	// ReplicatedOperationSchema is the durable prepare/activate/abort witness
	// for one exact relation-manifest rollout. It extends the one current
	// operation grammar; there is no parallel protocol generation.
	ReplicatedOperationSchema
	// ReplicatedOperationBackup is the catalog-RF3 lifecycle witness for one
	// complete certified group-vector export and non-serving restore boundary.
	ReplicatedOperationBackup
)

const (
	ReplicatedOperationPlanned ReplicatedOperationState = iota + 1
	ReplicatedOperationRunning
	ReplicatedOperationComplete
	ReplicatedOperationCancelled
)

// ReplicatedOperationRecord is a compact, string-free resumable controller
// witness. Cursor scalars are operation-kind-defined deterministic stage data.
type ReplicatedOperationRecord struct {
	ID                [32]byte                 `json:"id"`
	Kind              ReplicatedOperationKind  `json:"kind"`
	State             ReplicatedOperationState `json:"state"`
	Revision          uint64                   `json:"revision"`
	CatalogGeneration uint64                   `json:"catalog_generation"`
	Cursor            [8]uint64                `json:"cursor"`
	Proof             [32]byte                 `json:"proof"`
	IntentDigest      [32]byte                 `json:"intent_digest"`
	Intent            []byte                   `json:"intent"`
	// Execution retains one bounded exact action wave before any external
	// effect. It is replaced only after settlement or an observed phase change.
	Execution         []byte `json:"execution,omitempty"`
	ExecutionRevision uint64 `json:"execution_revision,omitempty"`
	ExecutionSettled  bool   `json:"execution_settled,omitempty"`
	// MoveBase is a replica move's bound snapshot base: the certificate
	// digest and the learner state it certifies. The move writes it once,
	// with the first witness that commits to that digest, and never changes
	// it, so recovery does not depend on a replica still retaining the
	// certificate after a later checkpoint replaces its WAL base.
	MoveBase []byte `json:"move_base,omitempty"`
}

func validReplicatedOperation(record ReplicatedOperationRecord) bool {
	return record.ID != ([32]byte{}) &&
		record.Kind >= ReplicatedOperationSplit && record.Kind <= ReplicatedOperationBackup &&
		record.State >= ReplicatedOperationPlanned && record.State <= ReplicatedOperationCancelled &&
		record.Revision != 0 && record.CatalogGeneration != 0 && record.Proof != ([32]byte{}) &&
		record.IntentDigest != ([32]byte{}) && len(record.Intent) != 0 &&
		len(record.Intent) <= maxReplicatedOperationIntentBytes &&
		sha256.Sum256(record.Intent) == record.IntentDigest && validReplicatedOperationExecution(record) &&
		(len(record.MoveBase) == 0 || record.Kind == ReplicatedOperationMove &&
			len(record.MoveBase) <= MaxReplicatedOperationMoveBaseBytes)
}

func validReplicatedOperationExecution(record ReplicatedOperationRecord) bool {
	if len(record.Execution) == 0 {
		return record.ExecutionRevision == 0 && !record.ExecutionSettled
	}
	return record.Kind == ReplicatedOperationSplit && len(record.Execution) <= MaxReplicatedOperationExecutionBytes &&
		record.ExecutionRevision != 0 && record.ExecutionRevision <= record.Revision &&
		record.State == ReplicatedOperationRunning
}

// Valid applies the same bounded record contract used by catalog-Raft
// admission. It grants no authority; callers still need conditional Submit.
func (record ReplicatedOperationRecord) Valid() bool { return validReplicatedOperation(record) }

// Equal reports exact logical and byte identity without making the record
// comparable merely for tests or settlement checks.
func (record ReplicatedOperationRecord) Equal(other ReplicatedOperationRecord) bool {
	return record.ID == other.ID && record.Kind == other.Kind && record.State == other.State &&
		record.Revision == other.Revision &&
		record.CatalogGeneration == other.CatalogGeneration && record.Cursor == other.Cursor &&
		record.Proof == other.Proof && record.IntentDigest == other.IntentDigest &&
		bytes.Equal(record.Intent, other.Intent) && bytes.Equal(record.Execution, other.Execution) &&
		record.ExecutionRevision == other.ExecutionRevision && record.ExecutionSettled == other.ExecutionSettled &&
		bytes.Equal(record.MoveBase, other.MoveBase)
}

// ReplicatedOperationDigest binds the exact canonical durable operation
// record. Callers use it as a compact witness only after the record reached a
// terminal state; it does not grant authority to advance that record.
func ReplicatedOperationDigest(record ReplicatedOperationRecord) [sha256.Size]byte {
	raw, err := appendReplicatedOperation(nil, record)
	if err != nil {
		return [sha256.Size]byte{}
	}
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("vibedb/replicated-operation-record/1\x00"))
	_, _ = hasher.Write(raw)
	var digest [sha256.Size]byte
	hasher.Sum(digest[:0])
	return digest
}

type replicatedOperationPayload struct {
	Kind              ReplicatedOperationKind  `json:"kind"`
	State             ReplicatedOperationState `json:"state"`
	Revision          uint64                   `json:"revision"`
	CatalogGeneration uint64                   `json:"catalog_generation"`
	Cursor            [8]uint64                `json:"cursor"`
	Proof             []byte                   `json:"proof"`
	IntentDigest      []byte                   `json:"intent_digest"`
	Intent            []byte                   `json:"intent"`
	Execution         []byte                   `json:"execution,omitempty"`
	ExecutionRevision uint64                   `json:"execution_revision,omitempty"`
	ExecutionSettled  bool                     `json:"execution_settled,omitempty"`
	MoveBase          []byte                   `json:"move_base,omitempty"`
}

func appendReplicatedOperation(dst []byte, record ReplicatedOperationRecord) ([]byte, error) {
	if !validReplicatedOperation(record) {
		return dst, ErrReplicatedCatalog
	}
	canonicalIntent, err := vibejson.AppendCanonicalize(nil, record.Intent)
	if err != nil || !bytes.Equal(canonicalIntent, record.Intent) {
		return dst, errors.Join(err, ErrReplicatedCatalog)
	}
	payload := replicatedOperationPayload{
		Kind: record.Kind, State: record.State, Revision: record.Revision,
		CatalogGeneration: record.CatalogGeneration, Cursor: record.Cursor,
		Proof: record.Proof[:], IntentDigest: record.IntentDigest[:], Intent: record.Intent,
		Execution: record.Execution, ExecutionRevision: record.ExecutionRevision, ExecutionSettled: record.ExecutionSettled,
		MoveBase: record.MoveBase,
	}
	raw, err := vibejson.Marshal(&payload)
	if err != nil {
		return dst, err
	}
	var identifierStorage [controlPlaneOperationIDBytes]byte
	identifier := appendReplicatedOperationDocumentID(identifierStorage[:0], record.ID)
	return appendControlPlaneDocument(dst, identifier, raw, MaxReplicatedOperationBytes)
}

func openReplicatedOperation(raw []byte) (ReplicatedOperationRecord, error) {
	if len(raw) == 0 || len(raw) > MaxReplicatedOperationBytes {
		return ReplicatedOperationRecord{}, ErrReplicatedCatalog
	}
	id, payloadBytes, err := openReplicatedOperationDocumentID(raw)
	if err != nil {
		return ReplicatedOperationRecord{}, err
	}
	var payload replicatedOperationPayload
	if err = vibejson.Unmarshal(payloadBytes, &payload); err != nil ||
		len(payload.Proof) != len(id) || len(payload.IntentDigest) != len(id) {
		return ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedCatalog)
	}
	record := ReplicatedOperationRecord{
		ID: id, Kind: payload.Kind, State: payload.State, Revision: payload.Revision,
		CatalogGeneration: payload.CatalogGeneration, Cursor: payload.Cursor,
		Intent: payload.Intent, Execution: payload.Execution,
		ExecutionRevision: payload.ExecutionRevision, ExecutionSettled: payload.ExecutionSettled,
		MoveBase: payload.MoveBase,
	}
	copy(record.Proof[:], payload.Proof)
	copy(record.IntentDigest[:], payload.IntentDigest)
	if !validReplicatedOperation(record) {
		return ReplicatedOperationRecord{}, ErrReplicatedCatalog
	}
	canonical, err := appendReplicatedOperation(nil, record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedCatalog)
	}
	return record, nil
}

type replicatedOperationDirectory struct {
	IDs [][]byte `json:"ids"`
}

func appendReplicatedOperationDirectory(dst []byte, ids [][32]byte) ([]byte, error) {
	if len(ids) > maxReplicatedOperations {
		return dst, ErrReplicatedCatalog
	}
	directory := replicatedOperationDirectory{IDs: make([][]byte, len(ids))}
	for index := range ids {
		if ids[index] == ([32]byte{}) || index != 0 && bytes.Compare(ids[index-1][:], ids[index][:]) >= 0 {
			return dst, ErrReplicatedCatalog
		}
		directory.IDs[index] = ids[index][:]
	}
	raw, err := vibejson.Marshal(&directory)
	if err != nil {
		return dst, err
	}
	return appendControlPlaneDocument(
		dst, replicatedOperationDirectoryDocumentID[:], raw,
		maxReplicatedOperationDirectoryBytes,
	)
}

func openReplicatedOperationDirectory(raw []byte) ([][32]byte, error) {
	if len(raw) == 0 || len(raw) > maxReplicatedOperationDirectoryBytes {
		return nil, ErrReplicatedCatalog
	}
	payload, err := openTypedControlPlaneDocument(
		raw, replicatedOperationDirectoryDocumentID[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil {
		return nil, err
	}
	var directory replicatedOperationDirectory
	if err = vibejson.Unmarshal(payload, &directory); err != nil || len(directory.IDs) > maxReplicatedOperations {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	ids := make([][32]byte, len(directory.IDs))
	for index := range directory.IDs {
		if len(directory.IDs[index]) != len(ids[index]) {
			return nil, ErrReplicatedCatalog
		}
		copy(ids[index][:], directory.IDs[index])
		if ids[index] == ([32]byte{}) || index != 0 && bytes.Compare(ids[index-1][:], ids[index][:]) >= 0 {
			return nil, ErrReplicatedCatalog
		}
	}
	canonical, err := appendReplicatedOperationDirectory(nil, ids)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	return ids, nil
}

// ReadOperationIDs returns the bounded, sorted replicated work directory.
// Absence is the canonical empty directory during bootstrap.
func (authority *ReplicatedCatalogAuthority) ReadOperationIDs(
	ctx context.Context,
) ([][32]byte, error) {
	result, err := authority.readRaw(
		ctx, replicatedOperationDirectoryKey[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil {
		return nil, err
	}
	if !result.Found {
		return nil, nil
	}
	return openReplicatedOperationDirectory(result.Value)
}

func (authority *ReplicatedCatalogAuthority) ReadOperation(
	ctx context.Context, id [32]byte,
) (ReplicatedOperationRecord, error) {
	key := replicatedOperationKey(id)
	result, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return ReplicatedOperationRecord{}, err
	}
	if !result.Found {
		return ReplicatedOperationRecord{}, ErrReplicatedOperationMissing
	}
	record, err := openReplicatedOperation(result.Value)
	if err != nil || record.ID != id {
		return ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedCatalog)
	}
	return record, nil
}

// SubmitOperation atomically creates the first immutable operation revision
// and inserts its identity into the replicated sorted work directory. A crash
// cannot strand an undiscoverable record or expose a directory entry without
// its plan. Exact retries are accepted by the same conditional batch.
func (authority *ReplicatedCatalogAuthority) SubmitOperation(
	ctx context.Context, record ReplicatedOperationRecord,
) error {
	return authority.SubmitOperations(ctx, []ReplicatedOperationRecord{record})
}

// SubmitOperations atomically admits a bounded move set into the replicated
// work directory. Every record and the complete sorted directory are one
// conditional replicated batch: controllers can observe all children or none,
// and an outcome-unknown retry reuses byte-identical command material. The
// children remain independent Raft-group sagas after admission, allowing
// snapshot/catch-up work to overlap while each catalog topology publication is
// serialized by its existing generation CAS.
func (authority *ReplicatedCatalogAuthority) SubmitOperations(
	ctx context.Context, records []ReplicatedOperationRecord,
) error {
	return authority.submitOperations(ctx, records, nil, false)
}

// SubmitOperationsIfDirectory admits records only against the directory used
// to check for overlapping work. The directory CAS also fences concurrent
// admissions between that check and replicated application.
func (authority *ReplicatedCatalogAuthority) SubmitOperationsIfDirectory(
	ctx context.Context, records []ReplicatedOperationRecord, expected [][32]byte,
) error {
	return authority.submitOperations(ctx, records, expected, true)
}

func (authority *ReplicatedCatalogAuthority) submitOperations(
	ctx context.Context, records []ReplicatedOperationRecord, expected [][32]byte, checkDirectory bool,
) error {
	if authority == nil || authority.session == nil || ctx == nil || len(records) == 0 ||
		len(records) > maxReplicatedOperations {
		return ErrReplicatedCatalog
	}
	ordered := slices.Clone(records)
	for index := range ordered {
		record := ordered[index]
		if !validReplicatedOperation(record) || record.Revision != 1 ||
			record.State != ReplicatedOperationPlanned {
			return ErrReplicatedCatalog
		}
	}
	slices.SortFunc(ordered, func(left, right ReplicatedOperationRecord) int {
		return bytes.Compare(left.ID[:], right.ID[:])
	})
	for index := 1; index < len(ordered); index++ {
		if ordered[index-1].ID == ordered[index].ID {
			return ErrReplicatedCatalog
		}
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	mutations, err := authority.prepareOperationAdmission(ctx, ordered, expected, checkDirectory)
	if err != nil {
		return err
	}
	result, err := authority.session.MutateBatch(ctx, mutations)
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}

// prepareOperationAdmission builds a directory-fenced admission batch while
// authority.mu is held. It is shared with enrollment handoff so the move and
// its parent reference become visible at the same durable boundary.
func (authority *ReplicatedCatalogAuthority) prepareOperationAdmission(
	ctx context.Context, ordered []ReplicatedOperationRecord, expected [][32]byte, checkDirectory bool,
) ([]NativeMutation, error) {
	directoryResult, err := authority.readRaw(
		ctx, replicatedOperationDirectoryKey[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil {
		return nil, err
	}
	var ids [][32]byte
	if directoryResult.Found {
		ids, err = openReplicatedOperationDirectory(directoryResult.Value)
		if err != nil {
			return nil, err
		}
	}
	if checkDirectory && !slices.Equal(ids, expected) {
		return nil, ErrReplicatedCatalogConflict
	}
	for _, record := range ordered {
		position := 0
		for position < len(ids) && bytes.Compare(ids[position][:], record.ID[:]) < 0 {
			position++
		}
		if position == len(ids) || ids[position] != record.ID {
			if len(ids) == maxReplicatedOperations {
				return nil, ErrReplicatedCatalog
			}
			ids = append(ids, [32]byte{})
			copy(ids[position+1:], ids[position:])
			ids[position] = record.ID
		}
	}
	authority.scratch = authority.scratch[:0]
	ends := make([]int, len(ordered))
	for index, record := range ordered {
		authority.scratch, err = appendReplicatedOperation(authority.scratch, record)
		if err != nil {
			return nil, err
		}
		ends[index] = len(authority.scratch)
	}
	recordBytes := len(authority.scratch)
	authority.scratch, err = appendReplicatedOperationDirectory(authority.scratch, ids)
	if err != nil {
		return nil, err
	}
	directoryBytes := authority.scratch[recordBytes:]
	directoryMutation := NativeMutation{
		Kind: replication.MutationPutAbsentOrEqual,
		Key:  replicatedOperationDirectoryKey[:], Value: directoryBytes,
	}
	if directoryResult.Found {
		digest := sha256.Sum256(directoryResult.Value)
		directoryMutation.Kind = replication.MutationPutDigestEqual
		directoryMutation.ExpectedValueLength = uint64(len(directoryResult.Value))
		directoryMutation.ExpectedValueDigest = replication.Digest(digest)
	}
	mutations := make([]NativeMutation, 0, len(ordered)+1)
	start := 0
	for index, record := range ordered {
		key := replicatedOperationKey(record.ID)
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
			Key: key[:], Value: authority.scratch[start:ends[index]]})
		start = ends[index]
	}
	mutations = append(mutations, directoryMutation)
	return mutations, nil
}

// PublishOperation creates revision one idempotently or CAS-replaces exactly
// the prior revision. Complete/cancelled records may only be retried unchanged.
func (authority *ReplicatedCatalogAuthority) PublishOperation(
	ctx context.Context, expectedRevision uint64, record ReplicatedOperationRecord,
) error {
	if authority == nil || authority.session == nil || ctx == nil ||
		!validReplicatedOperation(record) || record.Revision != expectedRevision+1 {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := replicatedOperationKey(record.ID)
	current, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return err
	}
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedOperation(authority.scratch, record)
	if err != nil {
		return err
	}
	var result NativeResult
	if !current.Found {
		if expectedRevision != 0 {
			return ErrReplicatedCatalogConflict
		}
		result, err = authority.session.PutIfAbsentOrEqual(ctx, key[:], authority.scratch)
	} else {
		prior, openErr := openReplicatedOperation(current.Value)
		if openErr != nil || prior.ID != record.ID || prior.Revision != expectedRevision ||
			prior.Kind != record.Kind || prior.State >= ReplicatedOperationComplete ||
			prior.IntentDigest != record.IntentDigest || !bytes.Equal(prior.Intent, record.Intent) {
			return errors.Join(openErr, ErrReplicatedCatalogConflict)
		}
		if !ValidReplicatedOperationSuccessor(prior, record) {
			return ErrReplicatedCatalogConflict
		}
		digest := sha256.Sum256(current.Value)
		result, err = authority.session.ComparePut(
			ctx, key[:], authority.scratch, uint64(len(current.Value)), replication.Digest(digest),
		)
	}
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}

// Split operation cursor slots. Slots 0-2 name the action (kind, child,
// catalog generation); a zero kind is the committed-preparation cursor.
const (
	// SplitCursorPhase is the phase high-water mark. It never decreases once
	// the cursor names an action.
	SplitCursorPhase = 3
	// SplitCursorOwner is the source evidence-owner member. Once nonzero it
	// never changes.
	SplitCursorOwner = 4
	// SplitCursorBarrier is the reason the split last waited instead of
	// acting; zero while it acts. It is the only slot a barrier writes.
	SplitCursorBarrier = 5
	// MaxSplitOperationPhase is the Complete phase.
	MaxSplitOperationPhase = 11
)

// ValidReplicatedOperationSuccessor is the catalog's successor rule for one
// operation row. An outcome-unknown wave can only be settled, never replaced.
// A split cursor that names an action keeps a non-decreasing phase and a
// write-once evidence owner, and never returns to preparation. A move's
// snapshot base is written once and then kept.
func ValidReplicatedOperationSuccessor(prior, next ReplicatedOperationRecord) bool {
	if len(prior.MoveBase) != 0 && !bytes.Equal(prior.MoveBase, next.MoveBase) {
		// A move's bound snapshot base is written once and never replaced.
		return false
	}
	if prior.Kind == ReplicatedOperationSplit && !validSplitCursorSuccessor(prior.Cursor, next.Cursor) {
		return false
	}
	if len(prior.Execution) != 0 && !prior.ExecutionSettled {
		// Observing an effect cannot discard an outcome-unknown request: every
		// destination must first settle the exact retained wave. A split may
		// still record why it waits.
		return sameOperationCursor(prior, next) && next.Proof == prior.Proof &&
			next.ExecutionRevision == prior.ExecutionRevision && bytes.Equal(next.Execution, prior.Execution)
	}
	if len(next.Execution) == 0 {
		return true
	}
	if next.ExecutionRevision == prior.ExecutionRevision {
		return prior.ExecutionSettled && next.ExecutionSettled && sameOperationCursor(prior, next) &&
			next.Proof == prior.Proof && bytes.Equal(next.Execution, prior.Execution)
	}
	return next.ExecutionRevision == next.Revision && !next.ExecutionSettled
}

func validSplitCursorSuccessor(prior, next [8]uint64) bool {
	if next[0] != 0 && (next[SplitCursorPhase] == 0 || next[SplitCursorPhase] > MaxSplitOperationPhase ||
		next[6] != 0 || next[7] != 0) {
		return false
	}
	if prior[0] == 0 {
		return true
	}
	return next[0] != 0 && next[SplitCursorPhase] >= prior[SplitCursorPhase] &&
		(prior[SplitCursorOwner] == 0 || next[SplitCursorOwner] == prior[SplitCursorOwner])
}

// sameOperationCursor compares the cursors a retained wave depends on. A
// split's barrier slot is not part of its action.
func sameOperationCursor(prior, next ReplicatedOperationRecord) bool {
	if prior.Kind == ReplicatedOperationSplit {
		return splitCursorWithoutBarrier(prior.Cursor) == splitCursorWithoutBarrier(next.Cursor)
	}
	return prior.Cursor == next.Cursor
}

func splitCursorWithoutBarrier(cursor [8]uint64) [8]uint64 {
	cursor[SplitCursorBarrier] = 0
	return cursor
}

// PublishReplicaMoveAbandonment is the sole exception to immutable operation
// intent: it atomically replaces a live move intent with the exact canonical
// abandonment witness while transitioning to Cancelled. The terminal record
// cannot be rewritten, and ordinary PublishOperation continues to reject
// intent replacement.
func (authority *ReplicatedCatalogAuthority) PublishReplicaMoveAbandonment(
	ctx context.Context, expectedRevision uint64, record ReplicatedOperationRecord,
) error {
	if authority == nil || authority.session == nil || ctx == nil ||
		!validReplicatedOperation(record) || record.Kind != ReplicatedOperationMove ||
		record.State != ReplicatedOperationCancelled || record.Revision != expectedRevision+1 {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := replicatedOperationKey(record.ID)
	current, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return err
	}
	if !current.Found {
		return ErrReplicatedCatalogConflict
	}
	prior, openErr := openReplicatedOperation(current.Value)
	if openErr != nil || prior.ID != record.ID || prior.Revision != expectedRevision ||
		prior.Kind != ReplicatedOperationMove || prior.State >= ReplicatedOperationComplete {
		return errors.Join(openErr, ErrReplicatedCatalogConflict)
	}
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedOperation(authority.scratch, record)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(current.Value)
	result, err := authority.session.ComparePut(ctx, key[:], authority.scratch,
		uint64(len(current.Value)), replication.Digest(digest))
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}

// DeleteOperation garbage-collects only a terminal record with the exact
// revision observed by the controller. Concurrent resume/advance cannot be
// erased; an already absent record is idempotent success.
func (authority *ReplicatedCatalogAuthority) DeleteOperation(
	ctx context.Context, id [32]byte, expectedRevision uint64,
) error {
	if authority == nil || authority.session == nil || ctx == nil ||
		id == ([32]byte{}) || expectedRevision == 0 {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := replicatedOperationKey(id)
	current, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return err
	}
	if !current.Found {
		directory, directoryErr := authority.ReadOperationIDs(ctx)
		if directoryErr != nil {
			return directoryErr
		}
		for index := range directory {
			if directory[index] == id {
				return ErrReplicatedCatalogConflict
			}
		}
		return nil
	}
	record, err := openReplicatedOperation(current.Value)
	if err != nil || record.ID != id || record.Revision != expectedRevision ||
		record.State < ReplicatedOperationComplete {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	directoryResult, err := authority.readRaw(
		ctx, replicatedOperationDirectoryKey[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil || !directoryResult.Found {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	ids, err := openReplicatedOperationDirectory(directoryResult.Value)
	if err != nil {
		return err
	}
	position := 0
	for position < len(ids) && ids[position] != id {
		position++
	}
	if position == len(ids) {
		return ErrReplicatedCatalogConflict
	}
	copy(ids[position:], ids[position+1:])
	ids = ids[:len(ids)-1]
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedOperationDirectory(authority.scratch, ids)
	if err != nil {
		return err
	}
	recordDigest := sha256.Sum256(current.Value)
	directoryDigest := sha256.Sum256(directoryResult.Value)
	result, err := authority.session.MutateBatch(ctx, []NativeMutation{
		{Kind: replication.MutationDeleteDigestEqual, Key: key[:],
			ExpectedValueLength: uint64(len(current.Value)),
			ExpectedValueDigest: replication.Digest(recordDigest)},
		{Kind: replication.MutationPutDigestEqual, Key: replicatedOperationDirectoryKey[:],
			Value: authority.scratch, ExpectedValueLength: uint64(len(directoryResult.Value)),
			ExpectedValueDigest: replication.Digest(directoryDigest)},
	})
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}
