package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/ext"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// Enabled extensions are cluster catalog state. Each catalog generation
// records the set, CREATE EXTENSION and DROP EXTENSION publish a new
// generation, and every gateway learns the set through the catalog it
// already follows. Statement execution resolves extensions only from the
// catalog generation it runs against: the gateway evaluates with that
// generation's Manager, and a statement pushed down to a shard carries the
// generation's canonical image so the shard evaluates exactly the same set.

// catalogExtensions is one immutable enabled-extension set. The Manager is
// built once and never mutated; DDL evaluates against a clone.
type catalogExtensions struct {
	installed []persistedCatalogExtension // sorted by Name
	image     string                      // canonical ext.Manager image, "" when empty
	manager   *ext.Manager
}

// noCatalogExtensions is the explicit empty set a decoded catalog document
// without extensions carries. A nil *catalogExtensions on a Snapshot instead
// means the snapshot was assembled from parts and inherits its predecessor's
// set when it is published.
var noCatalogExtensions = &catalogExtensions{manager: ext.NewManager()}

func newCatalogExtensions(installed []persistedCatalogExtension) (*catalogExtensions, error) {
	if len(installed) == 0 {
		return noCatalogExtensions, nil
	}
	type restoreRecord struct {
		Name   string `json:"name"`
		Schema string `json:"schema,omitempty"`
	}
	doc := struct {
		Version    int             `json:"version"`
		Extensions []restoreRecord `json:"extensions"`
	}{Version: 1, Extensions: make([]restoreRecord, len(installed))}
	for i, rec := range installed {
		if rec.Name == "" || (i > 0 && installed[i-1].Name >= rec.Name) {
			return nil, &CatalogError{Reason: "catalog extensions are not canonical"}
		}
		doc.Extensions[i] = restoreRecord{Name: rec.Name, Schema: rec.Schema}
	}
	raw, err := vibejson.Marshal(&doc)
	if err != nil {
		return nil, err
	}
	mgr := ext.NewManager()
	if err := mgr.Restore(raw); err != nil {
		return nil, &CatalogError{Reason: "catalog extensions: " + err.Error()}
	}
	return catalogExtensionsFromManager(mgr)
}

// catalogExtensionsFromManager freezes mgr's installed set. mgr must not be
// mutated afterwards.
func catalogExtensionsFromManager(mgr *ext.Manager) (*catalogExtensions, error) {
	installed := mgr.Installed()
	if len(installed) == 0 {
		return noCatalogExtensions, nil
	}
	image, err := mgr.Snapshot()
	if err != nil {
		return nil, err
	}
	out := &catalogExtensions{
		installed: make([]persistedCatalogExtension, len(installed)),
		image:     string(image),
		manager:   mgr,
	}
	for i, inst := range installed {
		out.installed[i] = persistedCatalogExtension{Name: inst.Name, Schema: inst.Schema}
	}
	return out, nil
}

func (e *catalogExtensions) empty() bool { return e == nil || len(e.installed) == 0 }

// ExtensionManager returns the extensions this catalog generation enables.
// The Manager is shared and immutable.
func (s *Snapshot) ExtensionManager() *ext.Manager {
	if s == nil || s.extensions == nil {
		return noCatalogExtensions.manager
	}
	return s.extensions.manager
}

// extensionImage is the canonical image a shard request carries.
func (s *Snapshot) extensionImage() string {
	if s == nil || s.extensions == nil {
		return ""
	}
	return s.extensions.image
}

func (s *Snapshot) persistedExtensions() []persistedCatalogExtension {
	if s == nil || s.extensions.empty() {
		return nil
	}
	return slices.Clone(s.extensions.installed)
}

// withCatalogExtensions returns a shallow copy of s recording set at
// generation.
func (s *Snapshot) withCatalogExtensions(set *catalogExtensions, generation uint64) *Snapshot {
	return s.withCatalogState(set, s.rbac, s.objects, generation)
}

// withCatalogState returns a shallow copy of s at generation recording the
// extension set and role catalog reference.
func (s *Snapshot) withCatalogState(set *catalogExtensions, rbac *catalogRBACRef, objects *catalogObjects, generation uint64) *Snapshot {
	out := &Snapshot{
		config:                         s.config,
		endpoints:                      s.endpoints,
		generation:                     generation,
		planner:                        s.planner,
		plannerIndexes:                 s.plannerIndexes,
		plannerIndexPaths:              s.plannerIndexPaths,
		plannerIndexRelations:          s.plannerIndexRelations,
		plannerGlobalIndexPrograms:     s.plannerGlobalIndexPrograms,
		plannerGlobalIndexPointers:     s.plannerGlobalIndexPointers,
		plannerGlobalPointerExtraBytes: s.plannerGlobalPointerExtraBytes,
		plannerIndexSpans:              s.plannerIndexSpans,
		plannerIndexStrings:            s.plannerIndexStrings,
		statistics:                     s.statistics,
		replicatedShards:               s.replicatedShards,
		replicatedReplicas:             s.replicatedReplicas,
		replicatedTables:               s.replicatedTables,
		replicatedTableDeclarations:    s.replicatedTableDeclarations,
		tableRetirement:                s.tableRetirement,
		durableRequestLedgerTopology:   s.durableRequestLedgerTopology,
		indexLineage:                   s.indexLineage,
		shardLineage:                   s.shardLineage,
		indexIDHighWater:               s.indexIDHighWater,
		shardGenerationHighWaters:      s.shardGenerationHighWaters,
		catalogLineagePresent:          s.catalogLineagePresent,
		planSeed:                       s.planSeed,
		liveStatistics:                 s.liveStatistics,
		liveStatsEpoch:                 s.liveStatsEpoch,
		extensions:                     set,
		rbac:                           rbac,
		propertyGraphs:                 s.propertyGraphs,
		objects:                        objects,
	}
	if generation == s.generation {
		out.planCache.Store(s.planCache.Load())
		out.graphPlans.Store(s.graphPlans.Load())
	} else if s.durableRequestLedgerTopology != nil {
		// The request-ledger topology is stamped with the generation that
		// carries it; the ranges themselves are unchanged.
		topology := cloneDurableRequestLedgerTopology(s.durableRequestLedgerTopology)
		topology.Generation = generation
		out.durableRequestLedgerTopology = topology
	}
	return out
}

// inheritCatalogDocuments gives next its predecessor's extension set,
// role catalog reference, property graph set and object list when next
// was assembled without them.
func inheritCatalogDocuments(current, next *Snapshot) *Snapshot {
	if next == nil || current == nil {
		return next
	}
	set, rbac, graphs, objects := next.extensions, next.rbac, next.propertyGraphs, next.objects
	if set == nil && !current.extensions.empty() {
		set = current.extensions
	}
	if rbac == nil && !current.rbac.empty() {
		rbac = current.rbac
	}
	if graphs == nil && !current.propertyGraphs.empty() {
		graphs = current.propertyGraphs
	}
	if objects == nil && !current.objects.empty() {
		objects = current.objects
	}
	if set == next.extensions && rbac == next.rbac && graphs == next.propertyGraphs && objects == next.objects {
		return next
	}
	out := next.withCatalogState(set, rbac, objects, next.generation)
	out.propertyGraphs = graphs
	return out
}

// ApplyExtensionDDL runs CREATE EXTENSION or DROP EXTENSION as one catalog
// publication: it evaluates the statement against the authoritative catalog
// head and conditionally replaces exactly that generation. A concurrent
// publication makes it re-evaluate against the newer head, so two racing
// CREATE EXTENSION statements yield one success and one 42710.
func ApplyExtensionDDL(ctx context.Context, authority *ReplicatedCatalogAuthority, tree *sqlast.Statement) error {
	if authority == nil || ctx == nil || tree == nil || (tree.CreateExtension == nil) == (tree.DropExtension == nil) {
		return fmt.Errorf("%w: invalid extension DDL", ErrReplicatedCatalog)
	}
	for {
		current, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		mgr := current.ExtensionManager().Clone()
		if create := tree.CreateExtension; create != nil {
			err = mgr.CreateExtension(create.Name, ext.CreateOptions{
				IfNotExists: create.IfNotExists, Schema: create.Schema,
				Version: create.Version, Cascade: create.Cascade,
			})
		} else if drop := tree.DropExtension; drop.IfExists {
			err = mgr.DropExtensionIfExists(drop.Name, drop.Cascade)
		} else {
			err = mgr.DropExtension(drop.Name, drop.Cascade)
		}
		if err != nil {
			return err
		}
		set, err := catalogExtensionsFromManager(mgr)
		if err != nil {
			return err
		}
		if set.image == current.extensionImage() {
			return nil // IF [NOT] EXISTS found nothing to change
		}
		next := current.withCatalogExtensions(set, current.Generation()+1)
		err = authority.Publish(ctx, current.Generation(), next)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrCatalogGenerationMismatch) && !errors.Is(err, ErrReplicatedCatalogConflict) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}
