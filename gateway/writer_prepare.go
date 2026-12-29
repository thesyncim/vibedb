package gateway

import (
	"bytes"
	"hash/maphash"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type preparedGlobalIndex struct {
	program        GlobalIndexProgram
	keyColumns     [4]int
	locatorColumns [distribution.KeyspaceWidth]int
	wholeDocument  bool
}

type flatInsertColumnOrdinal struct {
	start   int
	end     int
	ordinal int
}

type flatInsertColumnIndex struct {
	seed    maphash.Seed
	arena   []byte
	columns []flatInsertColumnOrdinal
	slots   []int
}

func buildFlatInsertColumnIndex(
	columns []*sqlast.PathExpr,
) (flatInsertColumnIndex, bool) {
	return buildFlatInsertColumnIndexSeed(columns, maphash.MakeSeed())
}

func buildFlatInsertColumnIndexSeed(
	columns []*sqlast.PathExpr,
	seed maphash.Seed,
) (flatInsertColumnIndex, bool) {
	if len(columns) == 0 {
		return flatInsertColumnIndex{}, false
	}
	maxInt := int(^uint(0) >> 1)
	arenaCapacity := len(columns)
	if arenaCapacity <= maxInt/16 {
		arenaCapacity *= 16
	}
	slotCount := 2
	for slotCount < len(columns) && slotCount <= maxInt/2 {
		slotCount <<= 1
	}
	if slotCount <= maxInt/2 {
		slotCount <<= 1
	}
	index := flatInsertColumnIndex{
		seed:    seed,
		arena:   make([]byte, 0, arenaCapacity),
		columns: make([]flatInsertColumnOrdinal, len(columns)),
		slots:   make([]int, slotCount),
	}
	mask := uint64(slotCount - 1)
	for i := range columns {
		column := &index.columns[i]
		column.start = len(index.arena)
		index.arena = columns[i].AppendPointer(index.arena)
		column.end = len(index.arena)
		column.ordinal = i
		slot := int(maphash.Bytes(index.seed, index.arena[column.start:column.end]) & mask)
		for {
			stored := index.slots[slot]
			if stored == 0 {
				index.slots[slot] = i + 1
				break
			}
			prior := index.columns[stored-1]
			if bytes.Equal(
				index.arena[prior.start:prior.end], index.arena[column.start:column.end],
			) {
				return index, true
			}
			slot = (slot + 1) & int(mask)
		}
	}
	return index, false
}

func (index *flatInsertColumnIndex) find(path string) (int, bool) {
	if index == nil || len(index.slots) == 0 {
		return 0, false
	}
	mask := uint64(len(index.slots) - 1)
	slot := int(maphash.String(index.seed, path) & mask)
	for {
		stored := index.slots[slot]
		if stored == 0 {
			return 0, false
		}
		column := index.columns[stored-1]
		if string(index.arena[column.start:column.end]) == path {
			return column.ordinal, true
		}
		slot = (slot + 1) & int(mask)
	}
}

// prepareWrite validates one mutating statement against the pinned catalog
// generation and records the routing metadata [PreparedPlan.BindWrite] binds
// against later. Like the read path it fails closed: a table with no placement,
// a statement kind with no single-shard form, or a shape that cannot be proven
// single-shard never becomes a dispatchable plan.
func (s *Snapshot) prepareWrite(plan *PreparedPlan, source string) error {
	stmt := &plan.statement
	var (
		where       *sqlast.Expr
		hasWhere    bool
		wholeDocIns bool
	)
	switch stmt.Kind {
	case sqlast.KindInsert:
		ins := stmt.Insert
		if ins == nil {
			return &PlanError{Reason: "malformed insert statement", cause: ErrDistributedWriteUnsupported}
		}
		wholeDocIns = len(ins.Columns) == 0
		if ins.Source != nil {
			plan.alwaysReason = "INSERT with a query source requires a distributed source plan"
			break
		}
		if len(ins.Rows) == 0 {
			plan.alwaysReason = "an INSERT requires at least one VALUES row"
			break
		}
	case sqlast.KindUpdate:
		upd := stmt.Update
		if upd == nil {
			return &PlanError{Reason: "malformed update statement", cause: ErrDistributedWriteUnsupported}
		}
		if upd.Filter == nil || upd.Filter.Where == nil {
			plan.alwaysReason = "an UPDATE without a shard-key predicate is a cross-shard scatter"
			break
		}
		where = upd.Filter.Where
		hasWhere = true
	case sqlast.KindDelete:
		del := stmt.Delete
		if del == nil {
			return &PlanError{Reason: "malformed delete statement", cause: ErrDistributedWriteUnsupported}
		}
		if del.Filter == nil || del.Filter.Where == nil {
			plan.alwaysReason = "a DELETE without a shard-key predicate is a cross-shard scatter"
			break
		}
		where = del.Filter.Where
		hasWhere = true
	default:
		return &WriteNotSupportedError{Kind: stmt.Kind}
	}

	plan.table = stmt.Table()
	if constraints := s.declaredTableConstraints(plan.table); stmt.Kind == sqlast.KindDelete {
		plan.writeNeedsTriggers = constraints.HasDeleteTriggers()
	} else {
		plan.writeNeedsTriggers = constraints.HasRowActions()
	}
	placement, spec, manifest, ok := s.plannerTableFor(plan.table)
	if !ok {
		return &PlanError{
			Table: plan.table, Reason: "no placement in pinned catalog generation",
			cause: ErrTableNotPlaced,
		}
	}
	if stmt.Kind == sqlast.KindInsert && stmt.Insert.OnConflictUpdate != nil {
		if _, replicated := s.replicatedTableAtBytes(byteview.Bytes(plan.table)); replicated {
			action := stmt.Insert.OnConflictUpdate
			if !replicatedConflictActionSupported(action) {
				return &PlanError{Table: plan.table,
					Reason: "RF3 conflict assignment shape is unsupported",
					cause:  ErrDistributedWriteUnsupported}
			}
			if clusterdriver.ReplicatedConflictProgram(action) {
				info, ok := s.declaredTableInfo(plan.table)
				if !ok {
					return &PlanError{Table: plan.table, Reason: "RF3 column conflict assignments require an authenticated declaration", cause: ErrDistributedWriteUnsupported}
				}
				if err := clusterdriver.ValidateReplicatedConflictAction(info, action); err != nil {
					return err
				}
			}
			// Authenticated native profiles freeze placement to the primary key.
			// The candidate selects its owner; atomic apply validates that every
			// selected postimage retains that exact key and current ownership.
			// Computed key assignments therefore need no syntactic whitelist or
			// coordinator preimage read. Unused branches stay lazy.
		} else if err := validateConflictShardKeyAssignments(stmt.Insert.OnConflictUpdate, placement.Columns); err != nil {
			return err
		}
	}
	if stmt.Kind == sqlast.KindInsert && (stmt.Insert.ConflictTarget != nil || len(stmt.Insert.ConflictTargets) != 0) {
		if entry, replicated := s.replicatedTableAtBytes(byteview.Bytes(plan.table)); replicated {
			profile, ok := s.replicatedTableProfileAt(entry)
			targets := stmt.Insert.ConflictTargets
			if len(targets) == 0 && stmt.Insert.ConflictTarget != nil {
				targets = []*sqlast.PathExpr{stmt.Insert.ConflictTarget}
			}
			matched := ok && len(targets) == len(profile.PrimaryKeys)
			if matched {
				var seenMask uint8
				for _, tgt := range targets {
					if tgt == nil {
						matched = false
						break
					}
					ptr := string(tgt.AppendPointer(nil))
					idx := slices.Index(profile.PrimaryKeys, ptr)
					if idx < 0 || seenMask&(uint8(1)<<idx) != 0 {
						matched = false
						break
					}
					seenMask |= uint8(1) << idx
				}
			}
			if !matched {
				pos := stmt.Insert.OnConflictPos
				if stmt.Insert.ConflictTarget != nil {
					pos = stmt.Insert.ConflictTarget.Pos
				} else if len(targets) > 0 && targets[0] != nil {
					pos = targets[0].Pos
				}
				return sqlast.NewFeatureNotSupportedError(source, pos,
					"ON CONFLICT target must be the declared primary key")
			}
		}
	}
	plan.distribution = placement.Distribution
	plan.spec = spec
	plan.manifest = manifest
	plan.params = stmt.Params()
	if hasWhere {
		plan.constraints = clusterdriver.CompileConstraintProgram(placement.Columns, where)
	}

	// Compile the shard-key pointers once per plan: whole-document inserts and
	// UPDATE replacement documents both route by reading them out of a JSON
	// document.
	if stmt.Kind == sqlast.KindUpdate || wholeDocIns {
		pointers := make([]vibejson.CompiledPointer, len(placement.Columns))
		for i, col := range placement.Columns {
			p, err := vibejson.CompilePointer(col)
			if err != nil {
				return &PlanError{
					Table: plan.table, Reason: "shard-key column " + col + " is not a compilable JSON pointer",
					cause: ErrDistributedWriteUnsupported,
				}
			}
			pointers[i] = p
		}
		plan.writeKeyPointers = pointers
	}
	// A flat insert supplies each shard-key ordinal from one named top-level
	// column, or relies on a declared DEFAULT/SERIAL/IDENTITY generator for an
	// omitted shard-key column. Build one byte-native ordinal index for both
	// shard and global-index routing.
	var insertColumns flatInsertColumnIndex
	var constraints *sqldriver.ClusterTableConstraints
	if stmt.Kind == sqlast.KindInsert && !wholeDocIns {
		ins := stmt.Insert
		var duplicate bool
		insertColumns, duplicate = buildFlatInsertColumnIndex(ins.Columns)
		if duplicate {
			return &PlanError{
				Table:  plan.table,
				Reason: "flat INSERT repeats a named column",
				cause:  ErrDistributedWriteUnsupported,
			}
		}
		constraints = s.declaredTableConstraints(plan.table)
		keyColumns := make([]int, len(placement.Columns))
		needPointers := false
		for ordinal, col := range placement.Columns {
			i, ok := insertColumns.find(col)
			if !ok {
				if constraints != nil && constraints.HasAutoValueFor(col) {
					keyColumns[ordinal] = -1
					needPointers = true
					continue
				}
				if ins.Source == nil {
					plan.missingKeyColumn = col
				} else {
					plan.alwaysReason = "shard-key column " + col + " is not a top-level insert column"
				}
				break
			}
			keyColumns[ordinal] = i
		}
		if plan.alwaysReason == "" {
			plan.writeKeyColumns = keyColumns
			if needPointers && len(plan.writeKeyPointers) == 0 {
				pointers := make([]vibejson.CompiledPointer, len(placement.Columns))
				for i, col := range placement.Columns {
					p, err := vibejson.CompilePointer(col)
					if err != nil {
						return &PlanError{
							Table: plan.table, Reason: "shard-key column " + col + " is not a compilable JSON pointer",
							cause: ErrDistributedWriteUnsupported,
						}
					}
					pointers[i] = p
				}
				plan.writeKeyPointers = pointers
			}
		}
	}
	if err := s.prepareGlobalIndexWrites(plan, wholeDocIns, insertColumns, constraints); err != nil {
		return err
	}
	if stmt.Kind == sqlast.KindInsert && stmt.Insert.HasConflictAction() {
		plan.writeInsertConflict = true
	}
	return nil
}

func replicatedConflictActionSupported(action *sqlast.InsertConflictUpdate) bool {
	return action == nil || action.WholeDocument() || clusterdriver.ReplicatedConflictProgram(action)
}

// Legacy shards lack an authenticated primary-key placement profile at apply.
// Restrict their key assignments to identity copies until they carry a postimage
// placement proof. Native RF3 profiles enforce that proof at atomic apply.
func validateConflictShardKeyAssignments(action *sqlast.InsertConflictUpdate, keys []string) error {
	if action.WholeDocument() {
		return nil // EXCLUDED is exactly the already-routed candidate document.
	}
	for _, pointer := range keys {
		root := strings.TrimPrefix(pointer, "/")
		if end := strings.IndexByte(root, '/'); end >= 0 {
			root = root[:end]
		}
		root = strings.ReplaceAll(strings.ReplaceAll(root, "~1", "/"), "~0", "~")
		for _, assignment := range action.Assignments {
			if assignment.Column != root {
				continue
			}
			if assignment.Value.Kind == sqlast.OperandExcluded && assignment.Value.Text == root {
				continue
			}
			if expr := assignment.Expr; expr != nil && expr.Kind == sqlast.ScalarPath && expr.Path != nil &&
				(expr.Path.Source == 0 || expr.Path.Source == 1) && len(expr.Path.Segments) == 1 && expr.Path.Segments[0].Key == root {
				continue
			}
			return ErrWriteShardKeyMove
		}
	}
	return nil
}

func hasComputedUpdateAssignments(statement *sqlast.Statement) bool {
	if statement == nil || statement.Kind != sqlast.KindUpdate ||
		statement.Update == nil {
		return false
	}
	for i := range statement.Update.Assignments {
		if statement.Update.Assignments[i].Expr != nil {
			return true
		}
	}
	return false
}

func (s *Snapshot) prepareGlobalIndexWrites(
	plan *PreparedPlan,
	wholeDocument bool,
	columns flatInsertColumnIndex,
	constraints *sqldriver.ClusterTableConstraints,
) error {
	indexes := s.Indexes(plan.table)
	if indexes.Len() == 0 {
		return nil
	}
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		metadata, _ := indexes.At(ordinal)
		if !metadata.Global() {
			continue
		}
		if !updateMayChangeGlobalIndex(&plan.statement, metadata) {
			continue
		}
		program, err := s.compileGlobalIndex(plan.table, metadata.Name, false)
		if err != nil {
			return err
		}
		prepared := preparedGlobalIndex{
			program:       program,
			wholeDocument: wholeDocument || plan.statement.Kind != sqlast.KindInsert,
		}
		if plan.statement.Kind == sqlast.KindInsert && !wholeDocument {
			for i := uint8(0); i < metadata.PathCount; i++ {
				column, ok := columns.find(metadata.Paths[i])
				if !ok {
					// An omitted column defaults to NULL (or to a table DEFAULT
					// materialized later in bindGlobalIndexInsertDocuments).
					prepared.keyColumns[i] = -1
				} else {
					prepared.keyColumns[i] = column
				}
			}
			for i := uint8(0); i < metadata.LocatorCount; i++ {
				column, ok := columns.find(metadata.LocatorPaths[i])
				if !ok {
					if constraints != nil && constraints.HasAutoValueFor(metadata.LocatorPaths[i]) {
						// An auto-generated locator column (e.g. BIGSERIAL/SERIAL/
						// IDENTITY PK) is populated during ApplyDefaultsWithIdentity
						// and bound later in bindGlobalIndexInsertDocuments.
						prepared.locatorColumns[i] = -1
						continue
					}
					if plan.statement.Insert.Source == nil {
						plan.missingKeyColumn = metadata.LocatorPaths[i]
						prepared.locatorColumns[i] = -1
						continue
					}
					return &PlanError{
						Table: plan.table,
						Reason: "global index " + metadata.Name +
							" locator path " + metadata.LocatorPaths[i] + " is absent from INSERT",
						cause: ErrGlobalIndexMaintenanceUnsupported,
					}
				}
				prepared.locatorColumns[i] = column
			}
		}
		plan.writeGlobalIndexes = append(plan.writeGlobalIndexes, prepared)
	}
	return nil
}

// updateMayChangeGlobalIndex proves maintenance unnecessary only from the SET
// targets, never from selectivity estimates. A top-level assignment can alter
// every descendant pointer. Locator paths include the primary and shard keys.
func updateMayChangeGlobalIndex(stmt *sqlast.Statement, metadata IndexMetadata) bool {
	if stmt == nil || stmt.Kind != sqlast.KindUpdate || stmt.Update == nil || len(stmt.Update.Assignments) == 0 {
		return true
	}
	overlaps := func(path string) bool {
		if path == "" || path[0] != '/' {
			return true
		}
		root := path[1:]
		if end := strings.IndexByte(root, '/'); end >= 0 {
			root = root[:end]
		}
		root = strings.ReplaceAll(strings.ReplaceAll(root, "~1", "/"), "~0", "~")
		for _, assignment := range stmt.Update.Assignments {
			if assignment.Column == root {
				return true
			}
		}
		return false
	}
	for _, path := range metadata.Paths[:metadata.PathCount] {
		if overlaps(path) {
			return true
		}
	}
	for _, path := range metadata.LocatorPaths[:metadata.LocatorCount] {
		if overlaps(path) {
			return true
		}
	}
	return false
}

func hasConflictExpressions(statement *sqlast.Statement) bool {
	if statement == nil || statement.Kind != sqlast.KindInsert || statement.Insert == nil || statement.Insert.OnConflictUpdate == nil {
		return false
	}
	if statement.Insert.OnConflictUpdate.Where != nil {
		return true
	}
	for _, assignment := range statement.Insert.OnConflictUpdate.Assignments {
		if assignment.Expr != nil {
			return true
		}
	}
	return false
}
