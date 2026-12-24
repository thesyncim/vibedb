package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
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

func (s *stmt) captureMutationInto(
	ctx context.Context,
	args []any,
	visit func(key, document []byte) error,
) error {
	defer clear(args)
	if err := s.coerceArgs(args); err != nil {
		return err
	}
	ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	d := s.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	if d.closed {
		return sqldriver.ErrBadConn
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		return err
	}
	if err := d.validateViewTableTargetLocked(s.mutation.Tree()); err != nil {
		return err
	}
	t, ok := d.tables[s.mutation.Table()]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, s.mutation.Table())
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return err
	}
	var assignments []sqlast.UpdateAssignment
	valueBytes := 0
	if s.mutation.Kind() == query.DMLUpdate {
		assignments = s.mutation.Tree().Update.Assignments
		if len(assignments) != 0 {
			if err := validateDeclaredColumnAssignments(
				s.mutation.Table(), t.meta, assignments,
			); err != nil {
				return err
			}
			if err := validateColumnAssignmentBindings(assignments, args); err != nil {
				return err
			}
			if err := s.conn.routeDelete(s.mutation, args); err != nil {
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
				ctx, s.mutation.Tree().Delete.Filter, jf, args, t, limits,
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
		newKey, keyErr := tableDocumentKey(t, document, limits.MaxKeyBytes)
		if keyErr != nil {
			return keyErr
		}
		for _, key := range keys {
			if key != newKey {
				return fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, newKey, key,
				)
			}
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
			var found bool
			scratch, found, err = snapshot.AppendRaw(
				scratch[:0], byteview.Bytes(key),
			)
			if err != nil {
				return err
			}
			if !found {
				return ErrTransactionConflict
			}
			scratch, err = decodeVRT1IfNeeded(nil, snapshot.TypedTupleSchema(), scratch)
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
			if !isSyntheticRowID(t.meta.PrimaryKey) {
				newKey, err := tableDocumentKey(t, replacement, limits.MaxKeyBytes)
				if err != nil {
					return err
				}
				if key != newKey {
					return fmt.Errorf(
						"%w: replacement key %q does not match selected key %q",
						ErrUpdatePrimaryKey, newKey, key,
					)
				}
			}
			if len(key) > limits.MaxBatchBytes-stagedBytes ||
				len(replacement) > limits.MaxBatchBytes-stagedBytes-len(key) {
				return fmt.Errorf(
					"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
					limits.MaxBatchBytes, s.mutation.Table(), durable.ErrBatchTooLarge,
				)
			}
			stagedBytes += len(key) + len(replacement)
		}
	}
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		var found bool
		scratch, found, err = snapshot.AppendRaw(scratch[:0], byteview.Bytes(key))
		if err != nil {
			return err
		}
		if !found {
			// The catalog mutex excludes every driver-mediated publisher. Treat a
			// disappearing selected key as a conflict instead of returning a
			// capture that could not describe the eventual mutation.
			return ErrTransactionConflict
		}
		scratch, err = decodeVRT1IfNeeded(nil, snapshot.TypedTupleSchema(), scratch)
		if err != nil {
			return err
		}
		if err := visit(byteview.Bytes(key), scratch); err != nil {
			return err
		}
	}
	return nil
}

func (s *stmt) captureMutationImagesInto(
	ctx context.Context,
	args []any,
	visit func(key, before, after []byte) error,
) error {
	defer clear(args)
	if err := s.coerceArgs(args); err != nil {
		return err
	}
	ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	d := s.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	if d.closed {
		return sqldriver.ErrBadConn
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		return err
	}
	if err := d.validateViewTableTargetLocked(s.mutation.Tree()); err != nil {
		return err
	}
	t, ok := d.tables[s.mutation.Table()]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, s.mutation.Table())
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return err
	}

	if s.mutation.Kind() == query.DMLInsert {
		return s.captureInsertConflictImagesLocked(ctx, args, t, limits, visit)
	}
	var (
		assignments        []sqlast.UpdateAssignment
		document           []byte
		keys               []string
		joinUpdateSeeds    []seedDocument
		hasJoinUpdateSeeds bool
	)
	switch s.mutation.Kind() {
	case query.DMLUpdate:
		assignments = s.mutation.Tree().Update.Assignments
		if len(assignments) != 0 {
			if err := validateDeclaredColumnAssignments(
				s.mutation.Table(), t.meta, assignments,
			); err != nil {
				return err
			}
			if err := validateColumnAssignmentBindings(assignments, args); err != nil {
				return err
			}
			if err := s.mutation.ValidateUpdateExpressionBindings(args); err != nil {
				return err
			}
			// A column UPDATE first proves that its predicate addresses one
			// physical shard. Per-row postimages below then prove that no row
			// moves out of that shard.
			if err := s.conn.routeDelete(s.mutation, args); err != nil {
				return err
			}
			if jf := s.mutation.JoinFilter(); jf != nil {
				keys, joinUpdateSeeds, err = s.conn.materializeUpdateFromJoinLocked(
					ctx, s.mutation, jf, args, t, assignments, limits, true, nil,
				)
				hasJoinUpdateSeeds = true
			} else {
				keys, err = s.conn.matchingKeysLocked(
					ctx, s.mutation, args, t, limits, 0,
				)
			}
		} else {
			document, err = operandDocument(
				s.mutation, s.mutation.Tree().Update.Doc, args,
			)
			if err == nil {
				document, err = applyGeneratedColumns(document, t.meta, limits.MaxDocumentBytes, false)
			}
			if err == nil {
				document, err = canonicalMutationCapturePostimage(
					document, limits.MaxDocumentBytes,
				)
			}
			if err == nil {
				err = s.conn.routeUpdate(s.mutation, args, document)
			}
			if err == nil {
				keys, err = s.conn.matchingKeysLocked(
					ctx, s.mutation, args, t, limits, len(document),
				)
			}
		}
	case query.DMLDelete:
		if err = s.conn.routeDelete(s.mutation, args); err == nil {
			if jf := s.mutation.JoinFilter(); jf != nil {
				keys, err = s.conn.matchingJoinKeysLocked(
					ctx, s.mutation.Tree().Delete.Filter, jf, args, t, limits,
				)
			} else {
				keys, err = s.conn.matchingKeysLocked(
					ctx, s.mutation, args, t, limits, 0,
				)
			}
		}
	default:
		return errors.New(
			"vibedb: internal mutation image capture requires UPDATE or DELETE",
		)
	}
	if err != nil {
		return err
	}
	var wholeDocumentKey string
	if s.mutation.Kind() == query.DMLUpdate && len(assignments) == 0 && !isSyntheticRowID(t.meta.PrimaryKey) {
		wholeDocumentKey, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if key != wholeDocumentKey {
				return fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, wholeDocumentKey, key,
				)
			}
		}
	}
	if len(keys) == 0 {
		return contextCheckpoint(ctx)
	}
	if t.collection == nil {
		return errors.New(
			"vibedb: selected mutation capture keys have no materialized table",
		)
	}
	snapshot, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()

	scratch := s.conn.pointRaw[:0]
	defer func() { s.conn.pointRaw = scratch[:0] }()
	postimages := make([]seedDocument, 0, len(keys))
	if s.mutation.Kind() == query.DMLUpdate {
		if hasJoinUpdateSeeds {
			postimages = joinUpdateSeeds
		} else if len(assignments) == 0 {
			if err := validateDocument(
				t.schema, document, limits.MaxDocumentBytes,
				&s.conn.insertTape,
			); err != nil {
				return err
			}
			for _, key := range keys {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				var found bool
				scratch, found, err = snapshot.AppendRaw(
					scratch[:0], byteview.Bytes(key),
				)
				if err != nil {
					return err
				}
				if !found {
					return ErrTransactionConflict
				}
				scratch, err = decodeVRT1IfNeeded(nil, snapshot.TypedTupleSchema(), scratch)
				if err != nil {
					return err
				}
				postimages = append(postimages, seedDocument{
					key: key, document: document,
				})
			}
		} else {
			stagedBytes := 0
			var routeScratch []byte
			for _, key := range keys {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				var found bool
				scratch, found, err = snapshot.AppendRaw(
					scratch[:0], byteview.Bytes(key),
				)
				if err != nil {
					return err
				}
				if !found {
					return ErrTransactionConflict
				}
				scratch, err = decodeVRT1IfNeeded(nil, snapshot.TypedTupleSchema(), scratch)
				if err != nil {
					return err
				}
				replacement, materializeErr := materializeColumnAssignmentsWithMeta(
					s.mutation, &s.conn.exec, scratch, assignments, args,
					limits.MaxDocumentBytes, t.meta, s.conn.exprEnv(),
				)
				if materializeErr != nil {
					return materializeErr
				}
				replacement, materializeErr = applyGeneratedColumns(
					replacement, t.meta, limits.MaxDocumentBytes, false,
				)
				if materializeErr != nil {
					return materializeErr
				}
				replacement, materializeErr = canonicalMutationCapturePostimage(
					replacement, limits.MaxDocumentBytes,
				)
				if materializeErr != nil {
					return materializeErr
				}
				if err := validateDocument(
					t.schema, replacement, limits.MaxDocumentBytes,
					&s.conn.insertTape,
				); err != nil {
					return err
				}
				if err := validateCheckConstraints(t.meta, replacement, s.conn.sqlClock()); err != nil {
					return err
				}
				routeScratch, err = s.conn.routeUpdateInto(
					s.mutation, args, replacement, routeScratch[:0],
				)
				if err != nil {
					return err
				}
				if !isSyntheticRowID(t.meta.PrimaryKey) {
					newKey, keyErr := tableDocumentKey(t, replacement, limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
					if key != newKey {
						return fmt.Errorf(
							"%w: replacement key %q does not match selected key %q",
							ErrUpdatePrimaryKey, newKey, key,
						)
					}
				}
				if len(key) > limits.MaxBatchBytes-stagedBytes ||
					len(replacement) > limits.MaxBatchBytes-stagedBytes-len(key) {
					return fmt.Errorf(
						"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
						limits.MaxBatchBytes, s.mutation.Table(),
						durable.ErrBatchTooLarge,
					)
				}
				postimages = append(postimages, seedDocument{
					key: key, document: replacement,
				})
				stagedBytes += len(key) + len(replacement)
			}
		}
		if !hasJoinUpdateSeeds {
			if err := checkTableUnique(ctx, t, postimages); err != nil {
				return err
			}
		}
	} else {
		// DELETE has no postimage to stage, but every old row must still be
		// readable before a callback can observe the first one.
		for _, key := range keys {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			var found bool
			scratch, found, err = snapshot.AppendRaw(
				scratch[:0], byteview.Bytes(key),
			)
			if err != nil {
				return err
			}
			if !found {
				return ErrTransactionConflict
			}
			scratch, err = decodeVRT1IfNeeded(nil, snapshot.TypedTupleSchema(), scratch)
			if err != nil {
				return err
			}
		}
	}

	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	for i, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		var found bool
		scratch, found, err = snapshot.AppendRaw(
			scratch[:0], byteview.Bytes(key),
		)
		if err != nil {
			return err
		}
		if !found {
			return ErrTransactionConflict
		}
		scratch, err = decodeVRT1IfNeeded(nil, snapshot.TypedTupleSchema(), scratch)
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
