package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CaptureMutationInto visits the exact primary keys and current documents an
// UPDATE or DELETE would target without publishing the mutation. Selection is
// performed by the same lowered DML statement as Exec, including its WHERE,
// ORDER BY, and LIMIT. Key and document bytes borrow session scratch and are
// valid only until visit returns.
func (p *Prepared) CaptureMutationInto(
	ctx context.Context,
	values []any,
	visit func(key, document []byte) error,
) error {
	if err := p.usable(); err != nil {
		return p.fail(err)
	}
	if visit == nil {
		return p.fail(errors.New("vibedb: mutation capture requires a visitor"))
	}
	if p.statement.mutation == nil ||
		(p.Kind() != sqlast.KindUpdate && p.Kind() != sqlast.KindDelete) {
		return p.fail(errors.New("vibedb: mutation capture requires UPDATE or DELETE"))
	}
	if p.Kind() == sqlast.KindUpdate {
		for i := range p.statement.mutation.Tree().Update.Assignments {
			assignment := &p.statement.mutation.Tree().Update.Assignments[i]
			if assignment.Expr == nil {
				continue
			}
			return p.fail(sqlast.NewFeatureNotSupportedError(
				p.statement.mutation.SQL(), assignment.Expr.Pos,
				"mutation capture cannot transport computed UPDATE postimages yet",
			))
		}
	}
	op, err := p.beginCall(ctx, values, true)
	if err != nil {
		return p.fail(err)
	}
	defer op.finish(nil)
	err = op.finish(p.statement.captureMutationInto(ctx, op.args, visit))
	if err != nil {
		return p.fail(err)
	}
	return nil
}

// CaptureMutationImagesInto visits the exact primary key, pre-mutation
// document, and post-mutation document for every row an UPDATE or DELETE would
// affect without publishing the mutation. DELETE supplies a nil after image.
// Selection and post-image construction use the same lowered statement,
// bindings, schema, routing, primary-key, batch, and unique-index checks as
// execution. Every row is preflighted before the first visitor call, and each
// computed UPDATE right-hand side is evaluated exactly once over its immutable
// old row.
//
// The three byte slices borrow capture-owned scratch and are valid only until
// visit returns. A caller that retains an image must copy it.
func (p *Prepared) CaptureMutationImagesInto(
	ctx context.Context,
	values []any,
	visit func(key, before, after []byte) error,
) error {
	if err := p.usable(); err != nil {
		return p.fail(err)
	}
	if visit == nil {
		return p.fail(errors.New(
			"vibedb: mutation image capture requires a visitor",
		))
	}
	isConflictInsert := p.statement.mutation != nil &&
		p.Kind() == sqlast.KindInsert &&
		p.statement.mutation.Tree().Insert != nil &&
		p.statement.mutation.Tree().Insert.HasConflictAction()
	if p.statement.mutation == nil ||
		(p.Kind() != sqlast.KindUpdate && p.Kind() != sqlast.KindDelete && !isConflictInsert) {
		return p.fail(errors.New(
			"vibedb: mutation image capture requires UPDATE, DELETE, or INSERT ON CONFLICT",
		))
	}
	op, err := p.beginCall(ctx, values, true)
	if err != nil {
		return p.fail(err)
	}
	defer op.finish(nil)
	err = op.finish(p.statement.captureMutationImagesInto(ctx, op.args, visit))
	if err != nil {
		return p.fail(err)
	}
	return nil
}

func (s *stmt) prepareMutationCaptureLocked(ctx context.Context) (*table, durable.Options, error) {
	d := s.conn.db
	if d.closed {
		return nil, durable.Options{}, sqldriver.ErrBadConn
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, durable.Options{}, err
	}
	if err := d.settleCatalogLocked(); err != nil {
		return nil, durable.Options{}, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		return nil, durable.Options{}, err
	}
	if err := d.validateViewTableTargetLocked(s.mutation.Tree()); err != nil {
		return nil, durable.Options{}, err
	}
	t, ok := d.tables.find(s.mutation.Table())
	if !ok {
		return nil, durable.Options{}, fmt.Errorf("%w: %q", ErrTableNotFound, s.mutation.Table())
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return nil, durable.Options{}, err
	}
	return t, limits, nil
}

func appendSnapshotDocOrConflict(snapshot *durable.Snapshot, dst []byte, key string) ([]byte, error) {
	out, found, err := snapshot.AppendDocument(dst, byteview.Bytes(key))
	if err != nil {
		return out, err
	}
	if !found {
		return out, ErrTransactionConflict
	}
	return out, nil
}

func checkUpdateReplacementKey(t *table, key string, replacement []byte, maxKeyBytes int) error {
	if isSyntheticRowID(t.meta.PrimaryKey) {
		return nil
	}
	newKey, err := t.documentKey(replacement, maxKeyBytes)
	if err != nil {
		return err
	}
	if key != newKey {
		return fmt.Errorf("%w: replacement key %q does not match selected key %q", ErrUpdatePrimaryKey, newKey, key)
	}
	return nil
}

func checkUpdateReplacementKeys(t *table, replacement []byte, keys []string, maxKeyBytes int) error {
	newKey, err := t.documentKey(replacement, maxKeyBytes)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if key != newKey {
			return fmt.Errorf("%w: replacement key %q does not match selected key %q", ErrUpdatePrimaryKey, newKey, key)
		}
	}
	return nil
}

func admitUpdateCaptureBytes(stagedBytes, keyLen, docLen, maxBatchBytes int, tableName string) (int, error) {
	if keyLen > maxBatchBytes-stagedBytes || docLen > maxBatchBytes-stagedBytes-keyLen {
		return stagedBytes, fmt.Errorf("vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w", maxBatchBytes, tableName, durable.ErrBatchTooLarge)
	}
	return stagedBytes + keyLen + docLen, nil
}

func (s *stmt) validateAndRouteColumnUpdate(
	t *table, assignments []sqlast.UpdateAssignment, args []any, validateExprBindings bool,
) error {
	if err := validateDeclaredColumnAssignments(s.mutation.Table(), t.meta, assignments); err != nil {
		return err
	}
	if err := validateColumnAssignmentBindings(assignments, args); err != nil {
		return err
	}
	if validateExprBindings {
		if err := s.mutation.ValidateUpdateExpressionBindings(args); err != nil {
			return err
		}
	}
	return s.conn.routeDelete(s.mutation, args)
}

func (s *stmt) captureMutationInto(
	ctx context.Context,
	args []any,
	visit func(key, document []byte) error,
) error {
	defer clear(args)
	args, err := s.completeArgs(args)
	if err != nil {
		return err
	}
	ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	d := s.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	t, limits, err := s.prepareMutationCaptureLocked(ctx)
	if err != nil {
		return err
	}
	var assignments []sqlast.UpdateAssignment
	valueBytes := 0
	if s.mutation.Kind() == query.DMLUpdate {
		assignments = s.mutation.Tree().Update.Assignments
		if len(assignments) != 0 {
			if err := s.validateAndRouteColumnUpdate(t, assignments, args, false); err != nil {
				return err
			}
		} else {
			document, documentErr := operandDocument(
				s.mutation, s.mutation.Tree().Update.Doc, args,
			)
			if documentErr != nil {
				return documentErr
			}
			document, documentErr = applyGeneratedColumns(document, t.meta, limits.MaxDocumentBytes, false)
			if documentErr != nil {
				return documentErr
			}
			if len(document) > limits.MaxDocumentBytes {
				return durable.ErrDocumentTooLarge
			}
			if err := s.conn.routeUpdate(s.mutation, args, document); err != nil {
				return err
			}
			valueBytes = len(document)
		}
	} else if err := s.conn.routeDelete(s.mutation, args); err != nil {
		return err
	}
	var keys []string
	joinUpdatePreflighted := false
	if jf := s.mutation.JoinFilter(); jf != nil {
		if s.mutation.Kind() == query.DMLUpdate {
			keys, _, err = s.conn.materializeUpdateFromJoinLocked(
				ctx, s.mutation, jf, args, t, assignments, limits, false, nil,
			)
			joinUpdatePreflighted = true
		} else {
			keys, err = s.conn.matchingJoinKeysLocked(
				ctx, s.mutation.Tree().Delete.Filter, jf, s.mutation.JoinKey(), args, t, limits,
			)
		}
	} else {
		keys, err = s.conn.matchingKeysLocked(
			ctx, s.mutation, args, t, limits, valueBytes,
		)
	}
	if err != nil {
		return err
	}
	if s.mutation.Kind() == query.DMLUpdate && len(assignments) == 0 && !isSyntheticRowID(t.meta.PrimaryKey) {
		document, documentErr := operandDocument(
			s.mutation, s.mutation.Tree().Update.Doc, args,
		)
		if documentErr != nil {
			return documentErr
		}
		if err := checkUpdateReplacementKeys(t, document, keys, limits.MaxKeyBytes); err != nil {
			return err
		}
	}
	if t.collection == nil || len(keys) == 0 {
		return nil
	}
	snapshot, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	scratch := s.conn.pointRaw[:0]
	defer func() { s.conn.pointRaw = scratch[:0] }()
	if len(assignments) != 0 && !joinUpdatePreflighted {
		// Preflight every post-image before exposing any old row to the visitor.
		// A later invalid replacement must not leave the caller with a prefix of
		// a capture that cannot describe one atomic mutation.
		stagedBytes := 0
		var routeScratch []byte
		for _, key := range keys {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			scratch, err = appendSnapshotDocOrConflict(snapshot, scratch[:0], key)
			if err != nil {
				return err
			}
			replacement, err := ApplyColumnAssignments(
				scratch, assignments, args, limits.MaxDocumentBytes,
			)
			if err != nil {
				return err
			}
			replacement, err = applyGeneratedColumns(replacement, t.meta, limits.MaxDocumentBytes, false)
			if err != nil {
				return err
			}
			if err := validateDocument(
				t.schema, replacement, limits.MaxDocumentBytes,
				&s.conn.insertTape,
			); err != nil {
				return err
			}
			routeScratch, err = s.conn.routeUpdateInto(
				s.mutation, args, replacement, routeScratch[:0],
			)
			if err != nil {
				return err
			}
			if err := checkUpdateReplacementKey(t, key, replacement, limits.MaxKeyBytes); err != nil {
				return err
			}
			stagedBytes, err = admitUpdateCaptureBytes(stagedBytes, len(key), len(replacement), limits.MaxBatchBytes, s.mutation.Table())
			if err != nil {
				return err
			}
		}
	}
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		// The catalog mutex excludes every driver-mediated publisher. Treat a
		// disappearing selected key as a conflict instead of returning a
		// capture that could not describe the eventual mutation.
		scratch, err = appendSnapshotDocOrConflict(snapshot, scratch[:0], key)
		if err != nil {
			return err
		}
		if err := visit(byteview.Bytes(key), scratch); err != nil {
			return err
		}
	}
	return nil
}

type captureImagesPlan struct {
	assignments        []sqlast.UpdateAssignment
	document           []byte
	keys               []string
	joinUpdateSeeds    []seedDocument
	hasJoinUpdateSeeds bool
}

func loadSnapshotDocChecked(
	ctx context.Context,
	snapshot *durable.Snapshot,
	dst []byte,
	key string,
) ([]byte, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst, err
	}
	return appendSnapshotDocOrConflict(snapshot, dst, key)
}

func (s *stmt) prepareCaptureImagesPlanLocked(
	ctx context.Context,
	t *table,
	limits durable.Options,
	args []any,
) (captureImagesPlan, error) {
	var plan captureImagesPlan
	var err error
	switch s.mutation.Kind() {
	case query.DMLUpdate:
		plan.assignments = s.mutation.Tree().Update.Assignments
		if len(plan.assignments) != 0 {
			// A column UPDATE first proves that its predicate addresses one
			// physical shard. Per-row postimages below then prove that no row
			// moves out of that shard.
			if err = s.validateAndRouteColumnUpdate(t, plan.assignments, args, true); err != nil {
				return plan, err
			}
			if jf := s.mutation.JoinFilter(); jf != nil {
				plan.keys, plan.joinUpdateSeeds, err = s.conn.materializeUpdateFromJoinLocked(
					ctx, s.mutation, jf, args, t, plan.assignments, limits, true, nil,
				)
				plan.hasJoinUpdateSeeds = true
			} else {
				plan.keys, err = s.conn.matchingKeysLocked(ctx, s.mutation, args, t, limits, 0)
			}
		} else {
			plan.document, err = operandDocument(s.mutation, s.mutation.Tree().Update.Doc, args)
			if err == nil {
				plan.document, err = applyGeneratedColumns(plan.document, t.meta, limits.MaxDocumentBytes, false)
			}
			if err == nil {
				plan.document, err = canonicalMutationCapturePostimage(plan.document, limits.MaxDocumentBytes)
			}
			if err == nil {
				err = s.conn.routeUpdate(s.mutation, args, plan.document)
			}
			if err == nil {
				plan.keys, err = s.conn.matchingKeysLocked(ctx, s.mutation, args, t, limits, len(plan.document))
			}
		}
	case query.DMLDelete:
		if err = s.conn.routeDelete(s.mutation, args); err == nil {
			if jf := s.mutation.JoinFilter(); jf != nil {
				plan.keys, err = s.conn.matchingJoinKeysLocked(
					ctx, s.mutation.Tree().Delete.Filter, jf, s.mutation.JoinKey(), args, t, limits,
				)
			} else {
				plan.keys, err = s.conn.matchingKeysLocked(ctx, s.mutation, args, t, limits, 0)
			}
		}
	default:
		return plan, errors.New("vibedb: internal mutation image capture requires UPDATE or DELETE")
	}
	if err != nil {
		return plan, err
	}
	if s.mutation.Kind() == query.DMLUpdate && len(plan.assignments) == 0 && !isSyntheticRowID(t.meta.PrimaryKey) {
		if err := checkUpdateReplacementKeys(t, plan.document, plan.keys, limits.MaxKeyBytes); err != nil {
			return plan, err
		}
	}
	return plan, nil
}

func (s *stmt) materializeCaptureColumnPostimage(
	t *table,
	limits durable.Options,
	key string,
	oldDoc []byte,
	assignments []sqlast.UpdateAssignment,
	args []any,
	routeScratch *[]byte,
	stagedBytes *int,
) ([]byte, error) {
	replacement, err := materializeColumnAssignmentsWithMeta(
		s.mutation, &s.conn.exec, oldDoc, assignments, args,
		limits.MaxDocumentBytes, t.meta, s.conn.exprEnv(),
	)
	if err != nil {
		return nil, err
	}
	replacement, err = applyGeneratedColumns(replacement, t.meta, limits.MaxDocumentBytes, false)
	if err != nil {
		return nil, err
	}
	replacement, err = canonicalMutationCapturePostimage(replacement, limits.MaxDocumentBytes)
	if err != nil {
		return nil, err
	}
	if err := validateDocument(t.schema, replacement, limits.MaxDocumentBytes, &s.conn.insertTape); err != nil {
		return nil, err
	}
	if err := t.meta.validateCheckConstraints(replacement, s.conn.sqlClock()); err != nil {
		return nil, err
	}
	*routeScratch, err = s.conn.routeUpdateInto(s.mutation, args, replacement, (*routeScratch)[:0])
	if err != nil {
		return nil, err
	}
	if err := checkUpdateReplacementKey(t, key, replacement, limits.MaxKeyBytes); err != nil {
		return nil, err
	}
	*stagedBytes, err = admitUpdateCaptureBytes(*stagedBytes, len(key), len(replacement), limits.MaxBatchBytes, s.mutation.Table())
	if err != nil {
		return nil, err
	}
	return replacement, nil
}

func (s *stmt) buildCaptureUpdatePostimagesLocked(
	ctx context.Context,
	t *table,
	limits durable.Options,
	snapshot *durable.Snapshot,
	args []any,
	plan *captureImagesPlan,
	scratch *[]byte,
) ([]seedDocument, error) {
	if plan.hasJoinUpdateSeeds {
		return plan.joinUpdateSeeds, nil
	}
	postimages := make([]seedDocument, 0, len(plan.keys))
	if len(plan.assignments) == 0 {
		if err := validateDocument(t.schema, plan.document, limits.MaxDocumentBytes, &s.conn.insertTape); err != nil {
			return nil, err
		}
		for _, key := range plan.keys {
			var err error
			*scratch, err = loadSnapshotDocChecked(ctx, snapshot, (*scratch)[:0], key)
			if err != nil {
				return nil, err
			}
			postimages = append(postimages, seedDocument{key: key, document: plan.document})
		}
	} else {
		stagedBytes := 0
		var routeScratch []byte
		for _, key := range plan.keys {
			var err error
			*scratch, err = loadSnapshotDocChecked(ctx, snapshot, (*scratch)[:0], key)
			if err != nil {
				return nil, err
			}
			replacement, err := s.materializeCaptureColumnPostimage(
				t, limits, key, *scratch, plan.assignments, args, &routeScratch, &stagedBytes,
			)
			if err != nil {
				return nil, err
			}
			postimages = append(postimages, seedDocument{key: key, document: replacement})
		}
	}
	if err := t.checkUnique(ctx, postimages); err != nil {
		return nil, err
	}
	return postimages, nil
}

func (s *stmt) captureMutationImagesInto(
	ctx context.Context,
	args []any,
	visit func(key, before, after []byte) error,
) error {
	defer clear(args)
	args, err := s.completeArgs(args)
	if err != nil {
		return err
	}
	ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	d := s.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	t, limits, err := s.prepareMutationCaptureLocked(ctx)
	if err != nil {
		return err
	}
	if s.mutation.Kind() == query.DMLInsert {
		return s.captureInsertConflictImagesLocked(ctx, args, t, limits, visit)
	}
	plan, err := s.prepareCaptureImagesPlanLocked(ctx, t, limits, args)
	if err != nil {
		return err
	}
	if len(plan.keys) == 0 {
		return contextCheckpoint(ctx)
	}
	if t.collection == nil {
		return errors.New("vibedb: selected mutation capture keys have no materialized table")
	}
	snapshot, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()

	scratch := s.conn.pointRaw[:0]
	defer func() { s.conn.pointRaw = scratch[:0] }()
	var postimages []seedDocument
	if s.mutation.Kind() == query.DMLUpdate {
		postimages, err = s.buildCaptureUpdatePostimagesLocked(ctx, t, limits, snapshot, args, &plan, &scratch)
		if err != nil {
			return err
		}
	} else {
		// DELETE has no postimage to stage, but every old row must still be
		// readable before a callback can observe the first one.
		for _, key := range plan.keys {
			scratch, err = loadSnapshotDocChecked(ctx, snapshot, scratch[:0], key)
			if err != nil {
				return err
			}
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	for i, key := range plan.keys {
		scratch, err = loadSnapshotDocChecked(ctx, snapshot, scratch[:0], key)
		if err != nil {
			return err
		}
		var after []byte
		if len(postimages) != 0 {
			after = postimages[i].document
		}
		if err := visit(byteview.Bytes(key), scratch, after); err != nil {
			return err
		}
	}
	return nil
}

// canonicalMutationCapturePostimage applies the same externally visible JSON
// boundary as durable primary mutation. Exact image capture must expose the
// bytes a successful write would publish, not the pre-storage spelling emitted
// by a document parameter or column patcher. Every postimage-dependent check is
// intentionally downstream of this seam.
func canonicalMutationCapturePostimage(
	document []byte,
	maxDocumentBytes int,
) ([]byte, error) {
	canonical, err := vibejson.AppendCanonicalize(nil, document)
	if err != nil {
		return nil, fmt.Errorf(
			"vibedb: canonicalize mutation postimage: %w", err,
		)
	}
	if len(canonical) > maxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return canonical, nil
}
