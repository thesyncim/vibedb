package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

type viewCatalogResolver struct {
	views *nameTable[*viewMeta]
}

func (r viewCatalogResolver) ResolveSQLView(
	name string,
) (query.SQLViewDefinition, bool, error) {
	meta, ok := r.views.find(name)
	return meta.resolve(ok, name)
}

type viewOverlayResolver struct {
	nameTable[*viewMeta]
	base *nameTable[*viewMeta]
}

func (r *viewOverlayResolver) find(name string) (*viewMeta, bool) {
	if meta, ok := r.nameTable.find(name); ok {
		return meta, true
	}
	return r.base.find(name)
}

func (r *viewOverlayResolver) lookup(name string) *viewMeta {
	meta, _ := r.find(name)
	return meta
}

func (r *viewOverlayResolver) ResolveSQLView(
	name string,
) (query.SQLViewDefinition, bool, error) {
	meta, ok := r.find(name)
	return meta.resolve(ok, name)
}

func (meta *viewMeta) resolve(ok bool, name string) (query.SQLViewDefinition, bool, error) {
	if !ok {
		return query.SQLViewDefinition{}, false, nil
	}
	if meta == nil {
		return query.SQLViewDefinition{}, false, fmt.Errorf(
			"vibedb: SQL view %q has null catalog metadata", name,
		)
	}
	return query.SQLViewDefinition{
		Name: name, Query: meta.Query, Columns: meta.Columns,
	}, true, nil
}

type viewDependency struct {
	name string
	pos  int
	meta *viewMeta
}

// preparedViewState is allocated only for view DDL or a query that actually
// expanded at least one view. Ordinary statements retain one nil sidecar and
// no view slices or lifecycle graph.
type preparedViewState struct {
	ddl          *preparedViewDDL
	dependencies []viewDependency
}

func (d *database) validateViewCatalog() error {
	if d.catalog.Views.len() == 0 {
		return nil
	}
	var stackNames [linearNameLimit]string
	names := d.catalog.Views.sortedNames(stackNames[:0])
	for _, name := range names {
		meta := d.catalog.Views.get(name)
		rebuilt, err := buildViewMeta(
			context.Background(), nil,
			name, meta.Query, meta.Columns,
			d.catalog.Views, d.tables, 0,
		)
		if err != nil {
			return fmt.Errorf(
				"vibedb: revalidate SQL catalog view %q: %w", name, err,
			)
		}
		if !meta.equal(rebuilt) {
			return fmt.Errorf(
				"vibedb: SQL catalog view %q metadata does not match its normalized query",
				name,
			)
		}
	}
	return nil
}

// View validation only needs table membership, independent of the storage engine.
func buildViewMeta[T *table | *tempTable](
	ctx context.Context,
	cancel *query.CancelFlag,
	name string,
	querySQL string,
	columns []string,
	views *nameTable[*viewMeta],
	tables *nameTable[T],
	positionBase int,
) (*viewMeta, error) {
	return buildViewMetaWithResolver(
		ctx, cancel, name, querySQL, columns,
		viewCatalogResolver{views: views},
		func(dep string) *viewMeta { return views.get(dep) },
		tables,
		positionBase,
	)
}

func duplicateViewOutputError(name, output string, positionBase int) error {
	return rebaseViewDefinitionError(fmt.Errorf(
		"%w: view %q output %q appears more than once; use an explicit view column list",
		ErrDuplicateViewColumn, name, output,
	), positionBase)
}

func newMaterializedViewMeta(definition *sqlast.CreateViewStmt, validated *viewMeta) (*tableMeta, vibejson.CompiledPointer, error) {
	primary, err := vibejson.CompilePointer(matViewPrimaryKey)
	if err != nil {
		return nil, vibejson.CompiledPointer{}, fmt.Errorf("vibedb: compile materialized view key pointer: %w", err)
	}
	meta := &tableMeta{
		PrimaryKey: matViewPrimaryKey,
		MaterializedView: &materializedViewMeta{
			Query:             strings.Clone(definition.QuerySQL),
			Columns:           cloneStringSlice(definition.Columns),
			Outputs:           cloneStringSlice(validated.Outputs),
			Populated:         !definition.WithNoData,
			ViewDependencies:  cloneStringSlice(validated.ViewDependencies),
			TableDependencies: cloneStringSlice(validated.TableDependencies),
		},
	}
	return meta, primary, nil
}

func isTableMatView(t *table) bool         { return t != nil && t.meta.isMaterializedView() }
func isTempMatView(t *tempTable) bool      { return t != nil && t.materialization != nil }
func identityTable(t *table) *table        { return t }
func tempTableWrapper(t *tempTable) *table { return t.asTableWrapper() }

func checkCreateMatViewName[T *table | *tempTable](
	def *sqlast.CreateViewStmt,
	tables *nameTable[T],
	views *nameTable[*viewMeta],
	graphs *nameTable[*propertyGraphMeta],
	isMatView func(T) bool,
) (skip bool, err error) {
	name := def.Name
	if tbl, exists := tables.find(name); exists {
		if isMatView(tbl) && def.IfNotExists {
			return true, nil
		}
		if !isMatView(tbl) {
			return false, fmt.Errorf("%w: relation %q is a table", ErrMaterializedViewExists, name)
		}
		return false, fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if _, exists := views.find(name); exists {
		return false, fmt.Errorf("%w: relation %q is a view", ErrMaterializedViewExists, name)
	}
	if graphs != nil {
		if _, exists := graphs.find(name); exists {
			return false, fmt.Errorf("%w: relation %q is a property graph", ErrMaterializedViewExists, name)
		}
	}
	return false, nil
}

func checkDropMatViewTarget[T *table | *tempTable](
	drop *sqlast.DropViewStmt,
	tables *nameTable[T],
	views *nameTable[*viewMeta],
	graphExists bool,
	isMatView func(T) bool,
) (tbl T, exists bool, err error) {
	if graphExists {
		return tbl, false, wrongPropertyGraphObjectType("DROP MATERIALIZED VIEW", drop.Name, drop.Pos)
	}
	if _, viewExists := views.find(drop.Name); viewExists {
		return tbl, false, wrongDropMaterializedViewObjectType(drop.Name, drop.Pos, "view")
	}
	tbl, exists = tables.find(drop.Name)
	if !exists {
		if drop.IfExists {
			return tbl, false, nil
		}
		return tbl, false, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, drop.Name)
	}
	if !isMatView(tbl) {
		return tbl, false, wrongDropMaterializedViewObjectType(drop.Name, drop.Pos, "table")
	}
	return tbl, true, nil
}

func checkRefreshMatViewTarget[T *table | *tempTable](
	refresh *sqlast.RefreshMaterializedViewStmt,
	tables *nameTable[T],
	views *nameTable[*viewMeta],
	graphExists bool,
	isMatView func(T) bool,
) (tbl T, err error) {
	if _, viewExists := views.find(refresh.Name); viewExists {
		return tbl, wrongRefreshMaterializedViewObjectType(refresh.Name, refresh.Pos, "view")
	}
	if graphExists {
		return tbl, wrongPropertyGraphObjectType("REFRESH MATERIALIZED VIEW", refresh.Name, refresh.Pos)
	}
	tbl, exists := tables.find(refresh.Name)
	if !exists {
		return tbl, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, refresh.Name)
	}
	if !isMatView(tbl) {
		return tbl, wrongRefreshMaterializedViewObjectType(refresh.Name, refresh.Pos, "table")
	}
	return tbl, nil
}

func checkDropViewTarget[T *table | *tempTable](
	drop *sqlast.DropViewStmt,
	tables *nameTable[T],
	views *nameTable[*viewMeta],
	graphExists bool,
	wrap func(T) *table,
) (exists bool, err error) {
	if graphExists {
		return false, wrongDropViewPropertyGraphObjectType(drop.Name, drop.Pos)
	}
	if tbl, tableExists := tables.find(drop.Name); tableExists {
		return false, wrongDropViewObjectType(drop.Name, drop.Pos, wrap(tbl))
	}
	if _, exists = views.find(drop.Name); !exists {
		if drop.IfExists {
			return false, nil
		}
		return false, fmt.Errorf("%w: %q", ErrViewNotFound, drop.Name)
	}
	return true, nil
}

func checkNewViewCount(orReplace bool, name string, count int) error {
	if err := checkCatalogViewCount(count); err != nil {
		prefix := "CREATE VIEW"
		if orReplace {
			prefix = "CREATE OR REPLACE VIEW"
		}
		return fmt.Errorf("vibedb: %s %q: %w", prefix, name, err)
	}
	return nil
}

func validateAnalyzeTarget(tableName string, pos int, columns []string, isView bool, tblMeta *tableMeta, tableExists, checkUnpopulated bool) error {
	if isView {
		return &wrongObjectTypeError{
			operation: "ANALYZE",
			name:      tableName,
			actual:    "view",
			expected:  "table",
			hint:      "ordinary views have no physical storage to analyze",
			pos:       pos,
		}
	}
	if !tableExists {
		return fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	if checkUnpopulated && tblMeta.isUnpopulatedMatView() {
		return fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW before ANALYZE",
			ErrMaterializedViewNotPopulated, tableName,
		)
	}
	return validateAnalyzeColumns(tableName, tblMeta, columns)
}

func buildViewMetaWithResolver[T *table | *tempTable](
	ctx context.Context,
	cancel *query.CancelFlag,
	name string,
	querySQL string,
	columns []string,
	resolver query.SQLViewResolver,
	lookupView func(string) *viewMeta,
	tables *nameTable[T],
	positionBase int,
) (*viewMeta, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	check := func() error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if cancel != nil && cancel.Canceled() {
			return query.ErrCanceled
		}
		return nil
	}
	definition := query.SQLViewDefinition{
		Name: name, Query: querySQL, Columns: columns,
	}
	tree, expansion, err := query.ExpandSQLViewDefinition(
		definition,
		resolver,
		query.SQLViewExpansionOptions{Check: check},
	)
	if err != nil {
		return nil, rebaseViewDefinitionError(err, positionBase)
	}
	prepared, err := query.PrepareParsedStatement(querySQL, tree)
	if err != nil {
		return nil, rebaseViewDefinitionError(err, positionBase)
	}
	outputs := prepared.Columns()
	if len(outputs) == 0 {
		prepared.Release()
		return nil, rebaseViewDefinitionError(
			errors.New("vibedb: a view must expose at least one output column"),
			positionBase,
		)
	}
	var seenOutputs bytemap.Set
	if len(outputs) > 16 {
		seenOutputs.Reserve(len(outputs))
	}
	for i := range outputs {
		if outputs[i] == "" || outputs[i] == "*" {
			prepared.Release()
			return nil, rebaseViewDefinitionError(sqlast.NewFeatureNotSupportedError(
				querySQL, 0,
				"a durable view requires an explicit stable name for every output column",
			), positionBase)
		}
		if len(outputs) > 16 {
			if !seenOutputs.AddString(outputs[i]) {
				prepared.Release()
				return nil, duplicateViewOutputError(name, outputs[i], positionBase)
			}
			continue
		}
		for previous := 0; previous < i; previous++ {
			if outputs[previous] == outputs[i] {
				prepared.Release()
				return nil, duplicateViewOutputError(name, outputs[i], positionBase)
			}
		}
	}
	ownedOutputs := cloneStringSlice(outputs)
	prepared.Release()

	physical := selectPhysicalDependencies(tree)
	if len(physical) > maxCatalogViewDependencies {
		return nil, fmt.Errorf(
			"vibedb: view %q has %d physical dependencies, maximum is %d",
			name, len(physical), maxCatalogViewDependencies,
		)
	}
	tableDependencies := make([]string, len(physical))
	for i := range physical {
		if err := check(); err != nil {
			return nil, err
		}
		if _, ok := tables.find(physical[i].name); !ok {
			return nil, rebaseViewDefinitionError(missingTableDependency(
				physical[i].name, physical[i].pos, false,
			), positionBase)
		}
		tableDependencies[i] = strings.Clone(physical[i].name)
	}
	if len(expansion.Dependencies) > maxCatalogViewDependencies {
		return nil, fmt.Errorf(
			"vibedb: view %q has %d view dependencies, maximum is %d",
			name, len(expansion.Dependencies), maxCatalogViewDependencies,
		)
	}
	viewDependencies := make([]string, len(expansion.Dependencies))
	for i := range expansion.Dependencies {
		dependency := expansion.Dependencies[i].Name
		if lookupView(dependency) == nil {
			return nil, rebaseViewDefinitionError(&viewDependencyError{
				name: dependency, pos: expansion.Dependencies[i].Pos,
			}, positionBase)
		}
		viewDependencies[i] = strings.Clone(dependency)
	}
	meta := &viewMeta{
		Query:             strings.Clone(querySQL),
		Columns:           cloneStringSlice(columns),
		Outputs:           ownedOutputs,
		ViewDependencies:  viewDependencies,
		TableDependencies: tableDependencies,
	}
	if err := validateCatalogViewMeta(name, meta); err != nil {
		return nil, rebaseViewDefinitionError(err, positionBase)
	}
	return meta, nil
}

type viewDefinitionError struct {
	err error
	pos int
}

func (e *viewDefinitionError) Error() string { return e.err.Error() }
func (e *viewDefinitionError) Unwrap() error { return e.err }
func (e *viewDefinitionError) Position() int { return e.pos }

func rebaseViewDefinitionError(err error, base int) error {
	if err == nil || base == 0 {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, query.ErrCanceled) {
		return err
	}
	position := 0
	var positioned interface{ Position() int }
	if errors.As(err, &positioned) {
		position = positioned.Position()
	} else {
		var parse *sqlast.ParseError
		if errors.As(err, &parse) {
			position = parse.Pos
		}
	}
	if position < 0 {
		position = 0
	}
	return &viewDefinitionError{err: err, pos: base + position}
}

func (left *viewMeta) equal(right *viewMeta) bool {
	if left == nil || right == nil || left.Query != right.Query {
		return left == right
	}
	return slices.Equal(left.Columns, right.Columns) &&
		slices.Equal(left.Outputs, right.Outputs) &&
		slices.Equal(left.ViewDependencies, right.ViewDependencies) &&
		slices.Equal(left.TableDependencies, right.TableDependencies)
}

func (c *conn) expandPreparedViews(
	ctx context.Context,
	source string,
	tree *sqlast.SelectStmt,
) ([]viewDependency, error) {
	if c.tx != nil {
		if c.tx.done {
			return nil, errors.New("vibedb: transaction is finished")
		}
		return c.expandPreparedViewsFromCatalog(ctx, source, tree, c.tx.views)
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	// viewMeta objects are immutable generations. Keep the catalog read lock
	// for the bounded admission/expansion pass instead of cloning the complete
	// map for every preparation. The dependency sidecar below retains only the
	// exact generation pointers it used, so those objects remain alive after
	// unlock even when a later DROP removes their map entries.
	dependencies, err := c.expandPreparedViewsFromCatalog(
		ctx, source, tree, c.db.catalog.Views,
	)
	c.db.mu.RUnlock()
	return dependencies, err
}

func (c *conn) expandPreparedViewsFromCatalog(
	ctx context.Context,
	source string,
	tree *sqlast.SelectStmt,
	views *nameTable[*viewMeta],
) ([]viewDependency, error) {
	if views.len() == 0 || !selectReferencesCatalogView(tree, views) {
		return nil, nil
	}
	check := func() error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if cancel := c.exec.Options.Cancel; cancel != nil && cancel.Canceled() {
			return query.ErrCanceled
		}
		return nil
	}
	expansion, err := query.ExpandSQLViews(
		source, tree, viewCatalogResolver{views: views},
		query.SQLViewExpansionOptions{Check: check},
	)
	if err != nil {
		return nil, err
	}
	dependencies := make([]viewDependency, len(expansion.Dependencies))
	for i := range expansion.Dependencies {
		dependency := expansion.Dependencies[i]
		meta := views.get(dependency.Name)
		if meta == nil {
			return nil, &viewDependencyError{name: dependency.Name, pos: dependency.Pos}
		}
		dependencies[i] = viewDependency{
			name: dependency.Name, pos: dependency.Pos, meta: meta,
		}
	}
	return dependencies, nil
}

// selectReferencesCatalogView is the exact, allocation-free admission check
// for the cold expander. It mirrors ExpandSQLViews' authored-AST traversal but
// stops at the first relation whose name is present in this immutable catalog
// cut. A large unrelated view catalog therefore adds neither O(view-count)
// copying nor expander-side allocations to ordinary SELECT preparation.
func selectReferencesCatalogView(
	tree *sqlast.SelectStmt,
	views *nameTable[*viewMeta],
) bool {
	_, _, exists := firstCatalogViewReference(tree, views)
	return exists
}

func firstCatalogViewReference(tree *sqlast.SelectStmt, views *nameTable[*viewMeta]) (name string, pos int, exists bool) {
	exists = sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		if _, exists := views.find(ref.Name); !exists {
			return false
		}
		name, pos = ref.Name, ref.Pos
		return true
	})
	return name, pos, exists
}

func rejectUnexpandedDMLViewReferences(
	source string,
	statement *sqlast.Statement,
	views *nameTable[*viewMeta],
) error {
	if statement == nil {
		return nil
	}
	var trees [2]*sqlast.SelectStmt
	switch statement.Kind {
	case sqlast.KindUpdate:
		trees[0], trees[1] = statement.Update.Filter, statement.Update.Returning
	case sqlast.KindDelete:
		trees[0], trees[1] = statement.Delete.Filter, statement.Delete.Returning
	default:
		return nil
	}
	if views.len() == 0 {
		return nil
	}
	for _, tree := range trees {
		name, pos, exists := firstCatalogViewReference(tree, views)
		if !exists {
			continue
		}
		return sqlast.NewFeatureNotSupportedError(
			source, pos,
			fmt.Sprintf("DML query source references durable view %q; view expansion is not yet wired into atomic mutation source planning", name),
		)
	}
	return nil
}

// rejectReboundPreparedDMLViewReferences is the execution-time twin of
// rejectUnexpandedDMLViewReferences. Preparation has already established that
// every nested relation is physical. If one of those authored names now maps
// to a durable view, continuing would run a stale physical mutation plan.
//
// The caller has already validated the mutation target, so a target-kind error
// remains 42809 and this source-generation error remains positioned 0A000.
// The all-nil/no-view and ordinary no-subquery paths allocate nothing.
func rejectReboundPreparedDMLViewReferences(
	statement *sqlast.Statement,
	views *nameTable[*viewMeta],
) error {
	if statement == nil || views.len() == 0 {
		return nil
	}
	var (
		operation string
		trees     [2]*sqlast.SelectStmt
	)
	switch statement.Kind {
	case sqlast.KindInsert:
		operation = "INSERT"
		if statement.Insert != nil {
			trees[0] = statement.Insert.Source
		}
	case sqlast.KindUpdate:
		operation = "UPDATE"
		trees[0], trees[1] = statement.Update.Filter, statement.Update.Returning
	case sqlast.KindDelete:
		operation = "DELETE"
		trees[0], trees[1] = statement.Delete.Filter, statement.Delete.Returning
	default:
		return nil
	}
	for _, tree := range trees {
		name, pos, exists := firstCatalogViewReference(tree, views)
		if exists {
			return newPreparedDMLViewSourceError(operation, name, pos)
		}
	}
	return nil
}

func (s *stmt) validateTransactionViewDependencies() error {
	if s.views == nil || len(s.views.dependencies) == 0 {
		return nil
	}
	if s.conn.tx == nil || s.conn.tx.done {
		return errors.New("vibedb: transaction is finished")
	}
	for i := range s.views.dependencies {
		dependency := &s.views.dependencies[i]
		if s.conn.tx.views.get(dependency.name) != dependency.meta {
			return &viewDependencyError{
				name: dependency.name, pos: dependency.pos, transaction: true,
			}
		}
	}
	return nil
}

func (s *stmt) validateViewDependenciesLocked() error {
	if s.views == nil {
		return nil
	}
	for i := range s.views.dependencies {
		dependency := &s.views.dependencies[i]
		if s.conn.db.catalog.Views.get(dependency.name) != dependency.meta {
			return &viewDependencyError{name: dependency.name, pos: dependency.pos}
		}
	}
	return nil
}

func (s *stmt) validatePreparedViewDependencies(ctx context.Context) error {
	if s.views == nil || len(s.views.dependencies) == 0 {
		return nil
	}
	if s.conn.memory != nil {
		for _, dependency := range s.views.dependencies {
			if s.conn.temps.views.get(dependency.name) != dependency.meta {
				return &viewDependencyError{name: dependency.name, pos: dependency.pos}
			}
		}
		return nil
	}
	if s.conn.tx != nil {
		return s.validateTransactionViewDependencies()
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return err
	}
	err := s.validateViewDependenciesLocked()
	s.conn.db.mu.RUnlock()
	return err
}
