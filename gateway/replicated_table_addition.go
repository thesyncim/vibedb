package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// A provisioning fragment is deliberately not a complete serving catalog: it
// cannot stand in for the authenticated ledger/control-plane topology.
// Keep its canonical envelope literal so provisioning reuses the
// generated persistedCatalog encoder.
const tableProvisionPrefix = `{"table_provision":`

func AppendReplicatedTableProvision(dst []byte, fragment *Snapshot) ([]byte, error) {
	if fragment == nil {
		return nil, ErrInvalidCatalog
	}
	pc := toPersisted(fragment)
	raw, err := marshalPersistedCatalog(&pc)
	if err != nil {
		return nil, err
	}
	if len(raw)+len(tableProvisionPrefix)+1 > 4<<20 {
		return nil, ErrCatalogTooLarge
	}
	dst = slices.Grow(dst, len(tableProvisionPrefix)+len(raw)+1)
	dst = append(dst, tableProvisionPrefix...)
	dst = append(dst, raw...)
	return append(dst, '}'), nil
}

func OpenReplicatedTableProvision(raw []byte) (*Snapshot, error) {
	if len(raw) == 0 || len(raw) > 4<<20 {
		return nil, ErrCatalogTooLarge
	}
	if !bytes.HasPrefix(raw, []byte(tableProvisionPrefix)) || raw[len(raw)-1] != '}' {
		return nil, ErrInvalidCatalog
	}
	raw = raw[len(tableProvisionPrefix) : len(raw)-1]
	var pc persistedCatalog
	if err := vibejson.Unmarshal(raw, &pc); err != nil {
		return nil, err
	}
	canonical, err := marshalPersistedCatalog(&pc)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, ErrInvalidCatalog
	}
	if pc.Version != catalogVersion || pc.Generation != 1 || pc.RequestLedger != nil {
		return nil, ErrInvalidCatalog
	}
	config, endpoints, indexes, statistics, err := pc.toConfig()
	if err != nil {
		return nil, err
	}
	descriptors, err := pc.replicatedDescriptors()
	if err != nil {
		return nil, err
	}
	profiles, err := pc.replicatedTableProfiles()
	if err != nil {
		return nil, err
	}
	return NewSnapshotWithReplicatedTableMetadata(config, endpoints, 1, indexes, statistics, descriptors, profiles, pc.replicatedTableDeclarations())
}

// BuildReplicatedTableAddition merges one explicitly provisioned independent
// distribution into the current catalog. The distribution carries exactly one
// base table (relation 1) plus the colocated relations of that table's own
// global indexes, and every index descriptor names only that base table. It
// cannot replace a table, alter a route, or change an existing endpoint. An
// identical declaration is resumable. This is a cold topology operation, not
// SQL execution or query fanout.
func BuildReplicatedTableAddition(current, addition *Snapshot) (*Snapshot, error) {
	if current == nil || addition == nil || current.generation == math.MaxUint64 ||
		len(addition.config.Distributions) != 1 || len(addition.config.Placements) == 0 ||
		len(addition.config.Manifests) != 1 || len(addition.replicatedTables) != len(addition.config.Placements) ||
		len(addition.replicatedShards) != 1 || addition.durableRequestLedgerTopology != nil {
		return nil, &CatalogError{Reason: "table addition requires one independent provisioned RF3 table"}
	}
	profiles := addition.replicatedTableProfiles()
	profile, placement, err := replicatedProvisionBase(addition, profiles)
	if err != nil {
		return nil, err
	}
	indexes := addition.indexDescriptors()
	if err := validateReplicatedProvisionRelations(addition, profile, profiles, indexes); err != nil {
		return nil, err
	}
	if current.tableRetirement != nil && (current.tableRetirement.Table == profile.Table ||
		current.tableRetirement.Distribution == placement.Distribution) {
		// A supervisor restart may still present the immutable provision fragment
		// while physical cleanup is pending. Treat that exact stale registration
		// as already retired; never republish its route.
		if current.tableRetirement.Table == profile.Table &&
			current.tableRetirement.Distribution == placement.Distribution {
			return current, nil
		}
		return nil, &CatalogError{Reason: "table addition conflicts with pending retirement cleanup"}
	}
	currentProfiles := current.replicatedTableProfiles()
	for _, existing := range currentProfiles {
		if existing.Table != profile.Table {
			continue
		}
		// Resume proves every provisioned relation, not only the base: a
		// colocated global relation is part of the same immutable proof.
		for _, origin := range profiles {
			if !replicatedProvisionRelationRetained(current, addition, currentProfiles, origin) {
				return nil, &CatalogError{Reason: "table addition conflicts with an existing table"}
			}
		}
		var oldDeclarations []ReplicatedTableDeclaration
		for _, d := range current.ReplicatedTableDeclarations() {
			if d.Table == profile.Table {
				oldDeclarations = append(oldDeclarations, d)
			}
		}
		if !replicatedProvisionDeclarationsMatch(existing.SchemaGeneration, profile.SchemaGeneration,
			oldDeclarations, addition.ReplicatedTableDeclarations()) {
			return nil, &CatalogError{Reason: "table declaration differs on resume"}
		}
		if !replicatedProvisionIndexesRetained(existing.SchemaGeneration, profile.SchemaGeneration,
			current.indexDescriptors(), indexes) {
			return nil, &CatalogError{Reason: "table index declaration differs on resume"}
		}
		return current, nil
	}
	if _, exists := current.Spec(placement.Distribution); exists {
		return nil, &CatalogError{Reason: "table addition distribution already exists"}
	}
	for _, added := range addition.config.Placements {
		if _, exists := current.Placement(added.Table); exists {
			return nil, &CatalogError{Reason: "table addition relation name already exists"}
		}
	}
	config := cloneConfig(current.config)
	config.Distributions = append(config.Distributions, addition.config.Distributions...)
	config.Placements = append(config.Placements, addition.config.Placements...)
	config.Manifests = append(config.Manifests, addition.config.Manifests...)
	endpoints := cloneEndpoints(current.endpoints)
	for id, address := range addition.endpoints {
		if previous, ok := endpoints[id]; ok && previous != address {
			return nil, &CatalogError{Reason: "table addition changes an endpoint"}
		}
		endpoints[id] = address
	}
	descriptors := append(current.replicatedDescriptors(), addition.replicatedDescriptors()...)
	nextProfiles := append(currentProfiles, profiles...)
	declarations := append(current.ReplicatedTableDeclarations(), addition.ReplicatedTableDeclarations()...)
	// The addition's index IDs were fixed at preparation; the lifetime
	// high-water check in advanceCatalogState rejects any reused below it.
	nextIndexes := append(current.indexDescriptors(), indexes...)
	next, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, current.generation+1, nextIndexes, current.statistics.Descriptors(), descriptors, nextProfiles, declarations)
	if err != nil {
		return nil, err
	}
	return advanceCatalogState(current, next)
}

// BuildReplicatedTableAdditionBatch merges one or more explicitly provisioned
// independent RF3 table distributions into current in a single atomic catalog
// generation cut (current.generation + 1). All additions are validated together
// so multi-table transactional CREATE TABLE commits publish atomically with zero
// partial visibility.
func BuildReplicatedTableAdditionBatch(current *Snapshot, additions []*Snapshot) (*Snapshot, error) {
	if current == nil || len(additions) == 0 || current.generation == math.MaxUint64 {
		return nil, &CatalogError{Reason: "table addition batch requires a live catalog and at least one provisioned RF3 table"}
	}
	if len(additions) == 1 {
		return BuildReplicatedTableAddition(current, additions[0])
	}
	config := cloneConfig(current.config)
	endpoints := cloneEndpoints(current.endpoints)
	descriptors := current.replicatedDescriptors()
	nextProfiles := current.replicatedTableProfiles()
	declarations := current.ReplicatedTableDeclarations()
	nextIndexes := current.indexDescriptors()

	seenDist := make(map[distribution.DistributionName]struct{}, len(additions))
	var seenRel bytemap.Set
	seenRel.Reserve(len(additions))
	addedAny := false

	for _, addition := range additions {
		if addition == nil || len(addition.config.Distributions) != 1 || len(addition.config.Placements) == 0 ||
			len(addition.config.Manifests) != 1 || len(addition.replicatedTables) != len(addition.config.Placements) ||
			len(addition.replicatedShards) != 1 || addition.durableRequestLedgerTopology != nil {
			return nil, &CatalogError{Reason: "table addition batch requires independent provisioned RF3 tables"}
		}
		profiles := addition.replicatedTableProfiles()
		profile, placement, err := replicatedProvisionBase(addition, profiles)
		if err != nil {
			return nil, err
		}
		indexes := addition.indexDescriptors()
		if err := validateReplicatedProvisionRelations(addition, profile, profiles, indexes); err != nil {
			return nil, err
		}
		if current.tableRetirement != nil && (current.tableRetirement.Table == profile.Table ||
			current.tableRetirement.Distribution == placement.Distribution) {
			return nil, &CatalogError{Reason: "table addition batch conflicts with pending retirement cleanup"}
		}
		if _, exists := current.Spec(placement.Distribution); exists {
			return nil, &CatalogError{Reason: "table addition distribution already exists"}
		}
		if _, dup := seenDist[placement.Distribution]; dup {
			return nil, &CatalogError{Reason: "table addition batch repeats distribution"}
		}
		seenDist[placement.Distribution] = struct{}{}
		for _, added := range addition.config.Placements {
			if _, exists := current.Placement(added.Table); exists {
				return nil, &CatalogError{Reason: "table addition relation name already exists"}
			}
			if !seenRel.AddString(added.Table) {
				return nil, &CatalogError{Reason: "table addition batch repeats relation name"}
			}
		}
		for id, address := range addition.endpoints {
			if previous, ok := endpoints[id]; ok && previous != address {
				return nil, &CatalogError{Reason: "table addition changes an endpoint"}
			}
			endpoints[id] = address
		}
		config.Distributions = append(config.Distributions, addition.config.Distributions...)
		config.Placements = append(config.Placements, addition.config.Placements...)
		config.Manifests = append(config.Manifests, addition.config.Manifests...)
		descriptors = append(descriptors, addition.replicatedDescriptors()...)
		nextProfiles = append(nextProfiles, profiles...)
		declarations = append(declarations, addition.ReplicatedTableDeclarations()...)
		nextIndexes = append(nextIndexes, indexes...)
		addedAny = true
	}
	if !addedAny {
		return current, nil
	}
	next, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, current.generation+1, nextIndexes, current.statistics.Descriptors(), descriptors, nextProfiles, declarations)
	if err != nil {
		return nil, err
	}
	return advanceCatalogState(current, next)
}

// replicatedProvisionBase selects the single base relation of a provisioning
// fragment. Selection never depends on profile order.
func replicatedProvisionBase(addition *Snapshot, profiles []ReplicatedTableProfile) (ReplicatedTableProfile, distribution.TablePlacement, error) {
	var base ReplicatedTableProfile
	found := 0
	for _, candidate := range profiles {
		if candidate.Relation == 1 {
			base = candidate
			found++
		}
	}
	placement, placed := addition.Placement(base.Table)
	if found != 1 || !placed {
		return ReplicatedTableProfile{}, distribution.TablePlacement{}, &CatalogError{Reason: "table addition requires exactly one base relation"}
	}
	return base, placement, nil
}

// Every non-base relation must be the hidden relation of exactly one global
// index on the base table, and every index must describe that base table. A
// fragment therefore cannot smuggle a second user table into a shared group.
func validateReplicatedProvisionRelations(addition *Snapshot, base ReplicatedTableProfile,
	profiles []ReplicatedTableProfile, indexes []IndexDescriptor,
) error {
	var ownerIdx bytemap.Table[uint32]
	ownerIdx.Reserve(len(indexes))
	ownerCounts := make([]int, 0, len(indexes))
	unmatched := 0
	for _, index := range indexes {
		if index.Table != base.Table {
			return &CatalogError{Reason: "table addition index names another table"}
		}
		if index.Flags&IndexGlobal != 0 {
			if idx, ok := ownerIdx.GetString(index.Relation); ok {
				ownerCounts[idx]++
			} else {
				ownerIdx.PutString(index.Relation, uint32(len(ownerCounts)))
				ownerCounts = append(ownerCounts, 1)
				unmatched++
			}
		}
	}
	distributionName := addition.config.Distributions[0].Name
	for _, candidate := range profiles {
		placement, placed := addition.Placement(candidate.Table)
		if !placed || placement.Distribution != distributionName {
			return &CatalogError{Reason: "table addition relation is outside its distribution"}
		}
		if candidate.Relation != 1 {
			idx, ok := ownerIdx.GetString(candidate.Table)
			if !ok || ownerCounts[idx] != 1 {
				return &CatalogError{Reason: "table addition relation is not one global index of its base table"}
			}
			ownerCounts[idx] = 0
			unmatched--
		} else if idx, ok := ownerIdx.GetString(candidate.Table); ok && ownerCounts[idx] > 0 {
			ownerCounts[idx] = 0
			unmatched--
		}
	}
	if unmatched != 0 {
		return &CatalogError{Reason: "table addition global index relation is not provisioned"}
	}
	return nil
}

func replicatedProvisionRelationRetained(current, addition *Snapshot, currentProfiles []ReplicatedTableProfile,
	origin ReplicatedTableProfile,
) bool {
	added, _ := addition.Placement(origin.Table)
	for _, existing := range currentProfiles {
		if existing.Table != origin.Table {
			continue
		}
		old, ok := current.Placement(origin.Table)
		return ok && replicatedProvisionProfileMatches(existing, origin) &&
			old.Distribution == added.Distribution && slices.Equal(old.Columns, added.Columns)
	}
	return false
}

func replicatedProvisionDeclarationsMatch(currentGeneration, originGeneration uint64,
	current, origin []ReplicatedTableDeclaration,
) bool {
	return currentGeneration > originGeneration || slices.Equal(current, origin)
}

// An authorized schema cut may drop a creation-time index; until one advances
// the generation every provisioned descriptor must still be present unchanged.
func replicatedProvisionIndexesRetained(currentGeneration, originGeneration uint64,
	current, origin []IndexDescriptor,
) bool {
	if currentGeneration > originGeneration {
		return true
	}
	for _, want := range origin {
		if !slices.ContainsFunc(current, func(have IndexDescriptor) bool {
			return have.IndexID == want.IndexID && have.Incarnation == want.Incarnation &&
				have.Table == want.Table && have.Name == want.Name && have.Relation == want.Relation &&
				slices.Equal(have.Paths, want.Paths) && slices.Equal(have.LocatorPaths, want.LocatorPaths) &&
				slices.Equal(have.PrimaryPaths, want.PrimaryPaths) && have.Flags == want.Flags && have.Lifecycle == want.Lifecycle
		}) {
			return false
		}
	}
	return true
}

func replicatedProvisionProfileMatches(current, origin ReplicatedTableProfile) bool {
	if current.Table != origin.Table || current.Relation != origin.Relation ||
		!slices.Equal(current.PrimaryKeys, origin.PrimaryKeys) || current.MaxKeyBytes != origin.MaxKeyBytes ||
		current.MaxDocumentBytes != origin.MaxDocumentBytes ||
		current.SchemaGeneration < origin.SchemaGeneration {
		return false
	}
	return current.SchemaGeneration != origin.SchemaGeneration ||
		current.LogicalSchemaDigest == origin.LogicalSchemaDigest
}

func appendProvisioningReadinessProbeKey(arity int) ([]byte, bool) {
	if arity < 1 || arity > distribution.KeyspaceWidth {
		return nil, false
	}
	var key []byte
	for i := 0; i < arity; i++ {
		var ok bool
		key, ok = orderedkey.AppendString(key, []byte("provisioning-readiness-probe"), orderedkey.Ascending)
		if !ok {
			return nil, false
		}
	}
	return key, true
}

// RegisterProvisionedTable publishes only after a linearizable native read
// proves the prepared group's serving fence. Publish uses the normal RF3
// compare-and-swap and retains unknown commands for exact retry. Settling a
// pending command also requires a certified read proving this table is already
// registered; another controller may own the authority's pending command.
func (authority *ReplicatedCatalogAuthority) RegisterProvisionedTable(ctx context.Context, addition *Snapshot) error {
	current, err := authority.Read(ctx)
	if err != nil {
		return err
	}
	next, err := BuildReplicatedTableAddition(current, addition)
	if err != nil {
		return err
	}
	// Registration is catalog provisioning, not a serving-health check. An
	// already registered table may be behind an authorized schema cut whose old
	// route is intentionally fenced; probing the immutable generation-one
	// provision in that state deadlocks gateway startup and prevents rollout
	// recovery. Live readiness is enforced by routed reads and the route gate.
	if next == current {
		return nil
	}
	if err := checkAddedReferences(next, addition); err != nil {
		return err
	}
	authorized, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := addition.ReplicatedRouteAt(0, replicas[:0])
	if !ok {
		return ErrReplicatedRoute
	}
	base, _, err := replicatedProvisionBase(addition, addition.replicatedTableProfiles())
	if err != nil {
		return err
	}
	key, ok := appendProvisioningReadinessProbeKey(len(base.PrimaryKeys))
	if !ok {
		return ErrReplicatedRoute
	}
	_, err = authority.executor.ReadPoint(authorized, route, ReplicatedPointRead{
		Relation: base.Relation, Key: key, MinimumApplied: 1,
		MaxValueBytes: base.MaxDocumentBytes, Linearizable: true,
	})
	if err != nil {
		return err
	}
	err = authority.Publish(ctx, current.generation, next)
	retried := false
	for retry := 0; retry < 3 && errors.Is(err, ErrReplicatedCatalogPending); retry++ {
		retried = true
		err = authority.RetryPending(ctx)
	}
	if err != nil || !retried {
		return err
	}
	// RetryPending settles only the session-owned bytes. They may belong to
	// an unrelated operation that prevented Publish from proposing this table.
	// Verify the requested effect without submitting a fresh command.
	current, err = authority.Read(ctx)
	if err != nil {
		// The requested publication is still unverified. Keep outer read-only
		// retry loops from treating this probe failure as permission to write.
		return errors.Join(ErrReplicatedCatalogPending, err)
	}
	next, err = BuildReplicatedTableAddition(current, addition)
	if err != nil {
		return errors.Join(ErrReplicatedCatalogConflict, err)
	}
	if next != current {
		return ErrReplicatedCatalogConflict
	}
	return nil
}

// RegisterProvisionedTableBatch verifies expectedCatalogGen (aborting with
// driver.ErrTransactionConflict / 40001 on mismatch), probes the linearizable
// serving fence of every prepared RF3 table group in additions, and publishes
// all additions in ONE single atomic catalog generation cut.
func (authority *ReplicatedCatalogAuthority) RegisterProvisionedTableBatch(
	ctx context.Context,
	expectedCatalogGen uint64,
	additions []*Snapshot,
) error {
	return authority.registerProvisionedTableBatch(ctx, expectedCatalogGen, additions, false)
}

// RegisterPromotionTableBatch requires live quorum proof even when a previous
// coordinator already published the batch. Ordinary restarts must not probe
// immutable registration routes that may have since been fenced by DDL.
func (authority *ReplicatedCatalogAuthority) RegisterPromotionTableBatch(
	ctx context.Context, expectedCatalogGen uint64, additions []*Snapshot,
) error {
	return authority.registerProvisionedTableBatch(ctx, expectedCatalogGen, additions, true)
}

func (authority *ReplicatedCatalogAuthority) registerProvisionedTableBatch(
	ctx context.Context, expectedCatalogGen uint64, additions []*Snapshot, promotion bool,
) error {
	if len(additions) == 0 {
		return nil
	}
	current, err := authority.Read(ctx)
	if err != nil {
		return err
	}
	if expectedCatalogGen != 0 && current.generation != expectedCatalogGen {
		return fmt.Errorf("%w: catalog generation advanced from %d to %d", driver.ErrTransactionConflict, expectedCatalogGen, current.generation)
	}
	next, err := BuildReplicatedTableAdditionBatch(current, additions)
	if err != nil {
		// Normal multi-table registration rejects existing distributions.
		// A promotion may resume only a fully published batch.
		if !promotion || len(additions) < 2 {
			return err
		}
		if next != current {
			if err := checkAddedReferences(next, additions...); err != nil {
				return err
			}
		}
		seen := make(map[distribution.DistributionName]struct{}, len(additions))
		for _, addition := range additions {
			if retained, checkErr := BuildReplicatedTableAddition(current, addition); checkErr != nil || retained != current {
				return err
			}
			dist := addition.config.Placements[0].Distribution
			if _, duplicate := seen[dist]; duplicate {
				return err
			}
			seen[dist] = struct{}{}
		}
		next = current
	}
	if next == current && !promotion {
		return nil
	}
	authorized, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	for _, addition := range additions {
		var replicas [ServingReplicaCount]ReplicatedEndpoint
		route, ok := addition.ReplicatedRouteAt(0, replicas[:0])
		if !ok {
			return ErrReplicatedRoute
		}
		base, _, err := replicatedProvisionBase(addition, addition.replicatedTableProfiles())
		if err != nil {
			return err
		}
		if next == current {
			if _, live := current.Placement(base.Table); !live {
				return ErrReplicatedCatalogConflict
			}
		}
		key, ok := appendProvisioningReadinessProbeKey(len(base.PrimaryKeys))
		if !ok {
			return ErrReplicatedRoute
		}
		if _, err := authority.executor.ReadPoint(authorized, route, ReplicatedPointRead{
			Relation: base.Relation, Key: key, MinimumApplied: 1,
			MaxValueBytes: base.MaxDocumentBytes, Linearizable: true,
		}); err != nil {
			return err
		}
	}
	if next == current {
		return nil
	}
	err = authority.Publish(ctx, current.generation, next)
	retried := false
	for retry := 0; retry < 3 && errors.Is(err, ErrReplicatedCatalogPending); retry++ {
		retried = true
		err = authority.RetryPending(ctx)
	}
	if err != nil || !retried {
		return err
	}
	current, err = authority.Read(ctx)
	if err != nil {
		return errors.Join(ErrReplicatedCatalogPending, err)
	}
	for _, addition := range additions {
		base, _, bErr := replicatedProvisionBase(addition, addition.replicatedTableProfiles())
		if bErr != nil {
			return errors.Join(ErrReplicatedCatalogConflict, bErr)
		}
		if _, exists := current.Placement(base.Table); !exists {
			return ErrReplicatedCatalogConflict
		}
	}
	return nil
}

func checkAddedReferences(next *Snapshot, additions ...*Snapshot) error {
	for _, addition := range additions {
		for _, declaration := range addition.ReplicatedTableDeclarations() {
			if err := checkReferencedTablesExist(next, declaration.Table); err != nil {
				return err
			}
		}
	}
	return nil
}
