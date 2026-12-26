package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

const maxClusterCatalogPropertyGraphs = 256

// Persistent property graphs are cluster catalog state, mirroring
// catalogExtensions. Each catalog generation records the canonical sorted
// set, CREATE/DROP PROPERTY GRAPH publishes a new generation via conditional
// CAS, and every gateway shares an immutable lock-free liveGraphPlan cache
// pinned to that generation.

type catalogPropertyGraphs struct {
	installed []persistedCatalogPropertyGraph // sorted by Name
	defs      []driver.SessionGraphDefinition // aligned with installed
	byName    *bytemap.Table[uint32]          // populated only when len > 8
}

// cachedPropertyGraphPlans holds immutable pre-planned liveGraphPlans for one
// Snapshot generation. Published via atomic.Pointer CompareAndSwap.
type cachedPropertyGraphPlans struct {
	plans []liveGraphPlan
	ready []bool
}

// noCatalogPropertyGraphs is the explicit empty set a decoded catalog document
// without property graphs carries. A nil *catalogPropertyGraphs on a Snapshot
// instead means the snapshot was assembled from parts and inherits its
// predecessor's set when published.
var noCatalogPropertyGraphs = &catalogPropertyGraphs{}

func persistedGraphToDef(rec persistedCatalogPropertyGraph) driver.SessionGraphDefinition {
	return driver.SessionGraphDefinition{
		Name:      rec.Name,
		Vertices:  rec.Vertices,
		Edges:     rec.Edges,
		VertexKey: rec.VertexKey,
		EdgeKey:   rec.EdgeKey,
		Source:    rec.Source,
		Target:    rec.Target,
		Predicate: driver.JoinPropertyGraphPredicate(rec.EdgeAlias, rec.EdgeWhere),
	}
}

func defToPersistedGraph(def driver.SessionGraphDefinition) persistedCatalogPropertyGraph {
	alias, where := driver.SplitPropertyGraphPredicate(def.Predicate)
	return persistedCatalogPropertyGraph{
		Name:      strings.Clone(def.Name),
		Vertices:  strings.Clone(def.Vertices),
		Edges:     strings.Clone(def.Edges),
		VertexKey: strings.Clone(def.VertexKey),
		EdgeKey:   strings.Clone(def.EdgeKey),
		Source:    strings.Clone(def.Source),
		Target:    strings.Clone(def.Target),
		EdgeAlias: strings.Clone(alias),
		EdgeWhere: strings.Clone(where),
	}
}

func newCatalogPropertyGraphs(installed []persistedCatalogPropertyGraph) (*catalogPropertyGraphs, error) {
	if len(installed) == 0 {
		return noCatalogPropertyGraphs, nil
	}
	if len(installed) > maxClusterCatalogPropertyGraphs {
		return nil, &CatalogError{Reason: fmt.Sprintf("catalog property graphs exceed limit %d", maxClusterCatalogPropertyGraphs)}
	}
	copied := make([]persistedCatalogPropertyGraph, len(installed))
	defs := make([]driver.SessionGraphDefinition, len(installed))
	var byName *bytemap.Table[uint32]
	if len(installed) > 8 {
		byName = bytemap.NewTable[uint32](len(installed))
	}
	for i, rec := range installed {
		if rec.Name == "" || (i > 0 && installed[i-1].Name >= rec.Name) {
			return nil, &CatalogError{Reason: "catalog property graphs are not canonical"}
		}
		if rec.Vertices == "" || rec.Edges == "" || rec.Source == "" || rec.Target == "" {
			return nil, &CatalogError{Reason: fmt.Sprintf("catalog property graph %q is incomplete", rec.Name)}
		}
		if (rec.EdgeAlias == "") != (rec.EdgeWhere == "") {
			return nil, &CatalogError{Reason: fmt.Sprintf("catalog property graph %q has invalid edge predicate", rec.Name)}
		}
		def := persistedGraphToDef(rec)
		if err := driver.ValidatePropertyGraphPredicate(def.Predicate); err != nil {
			return nil, &CatalogError{Reason: fmt.Sprintf("catalog property graph %q: %v", rec.Name, err)}
		}
		copied[i] = rec
		defs[i] = def
		if byName != nil {
			byName.PutString(rec.Name, uint32(i))
		}
	}
	return &catalogPropertyGraphs{installed: copied, defs: defs, byName: byName}, nil
}

func (g *catalogPropertyGraphs) empty() bool { return g == nil || len(g.installed) == 0 }

func (g *catalogPropertyGraphs) lookupIndex(name string) (int, bool) {
	if g == nil || len(g.installed) == 0 {
		return -1, false
	}
	if g.byName != nil {
		idx, ok := g.byName.GetString(name)
		return int(idx), ok
	}
	for i := range g.installed {
		if g.installed[i].Name == name {
			return i, true
		}
	}
	return -1, false
}

// HasPropertyGraphs reports whether this catalog generation declares any
// persistent property graphs.
func (s *Snapshot) HasPropertyGraphs() bool {
	return s != nil && !s.propertyGraphs.empty()
}

// PropertyGraph returns the persistent property graph definition named name.
func (s *Snapshot) PropertyGraph(name string) (driver.SessionGraphDefinition, bool) {
	if s == nil {
		return driver.SessionGraphDefinition{}, false
	}
	idx, ok := s.propertyGraphs.lookupIndex(name)
	if !ok {
		return driver.SessionGraphDefinition{}, false
	}
	return s.propertyGraphs.defs[idx], true
}

// PropertyGraphs returns all persistent property graphs in canonical order.
func (s *Snapshot) PropertyGraphs() []driver.PropertyGraphInfo {
	if s == nil || s.propertyGraphs.empty() {
		return nil
	}
	out := make([]driver.PropertyGraphInfo, len(s.propertyGraphs.installed))
	for i, rec := range s.propertyGraphs.installed {
		out[i] = driver.PropertyGraphInfo{
			Name:      rec.Name,
			Vertices:  rec.Vertices,
			Edges:     rec.Edges,
			VertexKey: rec.VertexKey,
			EdgeKey:   rec.EdgeKey,
			Source:    rec.Source,
			Target:    rec.Target,
			EdgeAlias: rec.EdgeAlias,
			EdgeWhere: rec.EdgeWhere,
		}
	}
	return out
}

// DependentPropertyGraph returns the first persistent property graph name that
// references table as its vertex or edge table, or "" if none does.
func (s *Snapshot) DependentPropertyGraph(table string) string {
	if s == nil || s.propertyGraphs.empty() {
		return ""
	}
	for _, rec := range s.propertyGraphs.installed {
		if rec.Vertices == table || rec.Edges == table {
			return rec.Name
		}
	}
	return ""
}

func (s *Snapshot) persistedPropertyGraphs() []persistedCatalogPropertyGraph {
	if s == nil || s.propertyGraphs.empty() {
		return nil
	}
	return slices.Clone(s.propertyGraphs.installed)
}

// cachedLiveGraphPlan resolves a persistent property graph name and returns
// the shared immutable liveGraphPlan for this catalog generation. Steady-state
// calls are lock-free and allocation-free.
func (s *Snapshot) cachedLiveGraphPlan(name string, budget int64) (liveGraphPlan, bool, error) {
	var zero liveGraphPlan
	if s == nil {
		return zero, false, nil
	}
	idx, ok := s.propertyGraphs.lookupIndex(name)
	if !ok {
		return zero, false, nil
	}
	n := len(s.propertyGraphs.installed)
	if cached := s.graphPlans.Load(); cached != nil && idx < len(cached.ready) && cached.ready[idx] {
		p := cached.plans[idx]
		if budget >= 0 && p.routeBytes >= budget {
			return zero, true, driver.ErrGraphLimit
		}
		return p, true, nil
	}
	def := s.propertyGraphs.defs[idx]
	built, err := planLiveGraph(s, def, -1)
	if err != nil {
		return zero, true, err
	}
	for {
		old := s.graphPlans.Load()
		if old != nil && idx < len(old.ready) && old.ready[idx] {
			p := old.plans[idx]
			if budget >= 0 && p.routeBytes >= budget {
				return zero, true, driver.ErrGraphLimit
			}
			return p, true, nil
		}
		next := &cachedPropertyGraphPlans{
			plans: make([]liveGraphPlan, n),
			ready: make([]bool, n),
		}
		if old != nil {
			copy(next.plans, old.plans)
			copy(next.ready, old.ready)
		}
		next.plans[idx] = built
		next.ready[idx] = true
		if s.graphPlans.CompareAndSwap(old, next) {
			break
		}
	}
	if budget >= 0 && built.routeBytes >= budget {
		return zero, true, driver.ErrGraphLimit
	}
	return built, true, nil
}

func (s *Snapshot) withCatalogPropertyGraphs(set *catalogPropertyGraphs, generation uint64) *Snapshot {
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
		extensions:                     s.extensions,
		rbac:                           s.rbac,
		propertyGraphs:                 set,
		objects:                        s.objects,
	}
	if generation == s.generation {
		out.planCache.Store(s.planCache.Load())
		out.graphPlans.Store(s.graphPlans.Load())
	} else if s.durableRequestLedgerTopology != nil {
		topology := cloneDurableRequestLedgerTopology(s.durableRequestLedgerTopology)
		topology.Generation = generation
		out.durableRequestLedgerTopology = topology
	}
	return out
}

func inheritCatalogPropertyGraphs(current, next *Snapshot) *Snapshot {
	if next == nil || next.propertyGraphs != nil || current == nil || current.propertyGraphs.empty() {
		return next
	}
	return next.withCatalogPropertyGraphs(current.propertyGraphs, next.generation)
}

// ApplyPropertyGraphDDL runs persistent CREATE PROPERTY GRAPH or DROP PROPERTY
// GRAPH as one conditional catalog publication.
func ApplyPropertyGraphDDL(ctx context.Context, authority *ReplicatedCatalogAuthority, tree *sqlast.Statement) error {
	if authority == nil || ctx == nil || tree == nil || (tree.CreatePropertyGraph == nil) == (tree.DropPropertyGraph == nil) {
		return fmt.Errorf("%w: invalid property graph DDL", ErrReplicatedCatalog)
	}
	for {
		current, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		installed := current.persistedPropertyGraphs()
		if create := tree.CreatePropertyGraph; create != nil {
			if _, exists := current.PropertyGraph(create.Name); exists {
				if create.IfNotExists {
					return nil
				}
				return fmt.Errorf("%w: %q", driver.ErrPropertyGraphExists, create.Name)
			}
			if _, exists := current.Placement(create.Name); exists {
				return fmt.Errorf("%w: relation %q already exists", driver.ErrPropertyGraphExists, create.Name)
			}
			if len(installed)+1 > maxClusterCatalogPropertyGraphs {
				return fmt.Errorf("%w: maximum is %d", driver.ErrTooManyPropertyGraphs, maxClusterCatalogPropertyGraphs)
			}
			def, err := driver.DescribePropertyGraph(create, "")
			if err != nil {
				return err
			}
			if err := driver.ValidatePropertyGraphPredicate(def.Predicate); err != nil {
				return err
			}
			if _, err := planLiveGraph(current, def, -1); err != nil {
				return err
			}
			rec := defToPersistedGraph(def)
			idx, _ := slices.BinarySearchFunc(installed, rec, func(a, b persistedCatalogPropertyGraph) int {
				return strings.Compare(a.Name, b.Name)
			})
			installed = slices.Insert(installed, idx, rec)
		} else {
			drop := tree.DropPropertyGraph
			if _, exists := current.Placement(drop.Name); exists {
				return fmt.Errorf("%w: DROP PROPERTY GRAPH requires a property graph; relation %q is a table", driver.ErrWrongObjectType, drop.Name)
			}
			idx := slices.IndexFunc(installed, func(r persistedCatalogPropertyGraph) bool { return r.Name == drop.Name })
			if idx < 0 {
				if drop.IfExists {
					return nil
				}
				return fmt.Errorf("%w: %q", driver.ErrPropertyGraphNotFound, drop.Name)
			}
			installed = slices.Delete(installed, idx, idx+1)
		}
		set, err := newCatalogPropertyGraphs(installed)
		if err != nil {
			return err
		}
		next := current.withCatalogPropertyGraphs(set, current.Generation()+1)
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

// DropPropertyGraphsForTable atomically removes every persistent property graph
// referencing table (used by cluster DROP TABLE ... CASCADE).
func DropPropertyGraphsForTable(ctx context.Context, authority *ReplicatedCatalogAuthority, table string) error {
	if authority == nil || ctx == nil || table == "" {
		return fmt.Errorf("%w: invalid property graph cascade drop", ErrReplicatedCatalog)
	}
	for {
		current, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		installed := current.persistedPropertyGraphs()
		kept := installed[:0]
		changed := false
		for _, rec := range installed {
			if rec.Vertices == table || rec.Edges == table {
				changed = true
				continue
			}
			kept = append(kept, rec)
		}
		if !changed {
			return nil
		}
		set, err := newCatalogPropertyGraphs(kept)
		if err != nil {
			return err
		}
		next := current.withCatalogPropertyGraphs(set, current.Generation()+1)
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

func checkClusterPropertyGraphsForAlter(
	current *Snapshot,
	table string,
	alt *sqlast.AlterTableStmt,
	ct *sqlast.CreateTableStmt,
	declarations []ReplicatedTableDeclaration,
) error {
	if current == nil || !current.HasPropertyGraphs() || alt == nil || ct == nil {
		return nil
	}
	tableInfoFromCT := func(decl *sqlast.CreateTableStmt) driver.TableInfo {
		var info driver.TableInfo
		info.Name = decl.Table
		if len(decl.PrimaryKey) > 0 {
			info.PrimaryKeys = make([]string, len(decl.PrimaryKey))
			for i, pk := range decl.PrimaryKey {
				if pk != nil {
					info.PrimaryKeys[i] = string(pk.AppendPointer(nil))
				}
			}
			info.PrimaryKey = info.PrimaryKeys[0]
		}
		for _, col := range decl.Columns {
			if col.Path == nil {
				continue
			}
			ptr := string(col.Path.AppendPointer(nil))
			info.Columns = append(info.Columns, driver.ColumnInfo{
				Path:     ptr,
				Types:    col.Type &^ sqlast.TypeNull,
				Required: col.Required || col.PrimaryKey || ptr == info.PrimaryKey,
			})
			if col.ForeignKey != nil {
				fk := driver.ForeignKeyInfo{
					RefTable: col.ForeignKey.RefTable,
				}
				fk.Columns = []string{ptr}
				if len(col.ForeignKey.RefColumns) > 0 && col.ForeignKey.RefColumns[0] != nil {
					fk.RefColumns = []string{string(col.ForeignKey.RefColumns[0].AppendPointer(nil))}
				}
				info.ForeignKeys = append(info.ForeignKeys, fk)
			} else if col.References != "" {
				info.ForeignKeys = append(info.ForeignKeys, driver.ForeignKeyInfo{
					Columns:  []string{ptr},
					RefTable: col.References,
				})
			}
		}
		for _, fkDef := range decl.ForeignKeys {
			var fk driver.ForeignKeyInfo
			fk.RefTable = fkDef.RefTable
			for _, p := range fkDef.Columns {
				if p != nil {
					fk.Columns = append(fk.Columns, string(p.AppendPointer(nil)))
				}
			}
			for _, p := range fkDef.RefColumns {
				if p != nil {
					fk.RefColumns = append(fk.RefColumns, string(p.AppendPointer(nil)))
				}
			}
			info.ForeignKeys = append(info.ForeignKeys, fk)
		}
		return info
	}
	proposed := tableInfoFromCT(ct)
	lookupInfo := func(name string) (driver.TableInfo, bool) {
		if name == table {
			return proposed, true
		}
		for _, decl := range declarations {
			if decl.Table == name {
				parsed, err := sqlast.ParseStatement(decl.CreateTable)
				if err == nil && parsed != nil && parsed.CreateTable != nil {
					return tableInfoFromCT(parsed.CreateTable), true
				}
			}
		}
		return current.lookupDeclaration(name)
	}
	var colPtr string
	if alt.Column.Path != nil {
		colPtr = string(alt.Column.Path.AppendPointer(nil))
	}
	for _, g := range current.PropertyGraphs() {
		if g.Vertices != table && g.Edges != table {
			continue
		}
		if g.Edges == table && (alt.Action == sqlast.AlterDropColumn || alt.Action == sqlast.AlterRenameColumn) && g.EdgeWhere != "" && colPtr != "" {
			if driver.PredicateReferencesColumn(g.EdgeAlias, g.EdgeWhere, colPtr) {
				return fmt.Errorf("%w: cannot alter column %q of table %q because property graph %q predicate depends on it", driver.ErrDependentObjects, strings.TrimPrefix(colPtr, "/"), table, g.Name)
			}
		}
		v, vok := lookupInfo(g.Vertices)
		e, eok := lookupInfo(g.Edges)
		if !vok || !eok {
			continue
		}
		if len(v.PrimaryKeys) != 1 || len(e.PrimaryKeys) != 1 ||
			(g.VertexKey != "" && g.VertexKey != v.PrimaryKey) ||
			(g.EdgeKey != "" && g.EdgeKey != e.PrimaryKey) ||
			!graphColumn(v, v.PrimaryKey) || !graphColumn(e, g.Source) || !graphColumn(e, g.Target) {
			return fmt.Errorf("%w: cannot alter table %q because property graph %q depends on its key and endpoint columns", driver.ErrDependentObjects, table, g.Name)
		}
		var srcFK, dstFK bool
		for _, fk := range e.ForeignKeys {
			if len(fk.Columns) == 1 && fk.RefTable == v.Name && (len(fk.RefColumns) == 0 || len(fk.RefColumns) == 1 && fk.RefColumns[0] == v.PrimaryKey) {
				srcFK = srcFK || fk.Columns[0] == g.Source
				dstFK = dstFK || fk.Columns[0] == g.Target
			}
		}
		if !srcFK || !dstFK {
			return fmt.Errorf("%w: cannot alter table %q because property graph %q depends on its foreign keys", driver.ErrDependentObjects, table, g.Name)
		}
	}
	return nil
}
