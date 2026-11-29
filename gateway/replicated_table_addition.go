package gateway

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson"
)

// A provisioning fragment is deliberately not a complete serving catalog: it
// cannot stand in for the authenticated ledger/control-plane topology.
type replicatedTableProvisionDocument struct {
	TableProvision persistedCatalog `json:"table_provision"`
}

func AppendReplicatedTableProvision(dst []byte, fragment *Snapshot) ([]byte, error) {
	if fragment == nil {
		return nil, ErrInvalidCatalog
	}
	document := replicatedTableProvisionDocument{TableProvision: toPersisted(fragment)}
	raw, err := vibejson.Marshal(&document)
	if err != nil {
		return nil, err
	}
	if len(raw) > 4<<20 {
		return nil, ErrCatalogTooLarge
	}
	return append(dst, raw...), nil
}

func OpenReplicatedTableProvision(raw []byte) (*Snapshot, error) {
	if len(raw) == 0 || len(raw) > 4<<20 {
		return nil, ErrCatalogTooLarge
	}
	var document replicatedTableProvisionDocument
	if err := vibejson.Unmarshal(raw, &document); err != nil {
		return nil, err
	}
	canonical, err := vibejson.Marshal(&document)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, ErrInvalidCatalog
	}
	pc := document.TableProvision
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
	owners := make(map[string]int, len(indexes))
	for _, index := range indexes {
		if index.Table != base.Table {
			return &CatalogError{Reason: "table addition index names another table"}
		}
		if index.Flags&IndexGlobal != 0 {
			owners[index.Relation]++
		}
	}
	distributionName := addition.config.Distributions[0].Name
	for _, candidate := range profiles {
		placement, placed := addition.Placement(candidate.Table)
		if !placed || placement.Distribution != distributionName {
			return &CatalogError{Reason: "table addition relation is outside its distribution"}
		}
		if candidate.Relation != 1 && owners[candidate.Table] != 1 {
			return &CatalogError{Reason: "table addition relation is not one global index of its base table"}
		}
		delete(owners, candidate.Table)
	}
	if len(owners) != 0 {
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
				have.PrimaryPath == want.PrimaryPath && have.Flags == want.Flags && have.Lifecycle == want.Lifecycle
		}) {
			return false
		}
	}
	return true
}

func replicatedProvisionProfileMatches(current, origin ReplicatedTableProfile) bool {
	if current.Table != origin.Table || current.Relation != origin.Relation ||
		current.PrimaryKey != origin.PrimaryKey || current.MaxKeyBytes != origin.MaxKeyBytes ||
		current.MaxDocumentBytes != origin.MaxDocumentBytes ||
		current.SchemaGeneration < origin.SchemaGeneration {
		return false
	}
	return current.SchemaGeneration != origin.SchemaGeneration ||
		current.LogicalSchemaDigest == origin.LogicalSchemaDigest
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
	authorized, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := addition.ReplicatedRouteAt(0, replicas[:0])
	if !ok {
		return ErrReplicatedRoute
	}
	key, ok := orderedkey.AppendString(nil, []byte("provisioning-readiness-probe"), orderedkey.Ascending)
	if !ok {
		return ErrReplicatedRoute
	}
	base, _, err := replicatedProvisionBase(addition, addition.replicatedTableProfiles())
	if err != nil {
		return err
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
