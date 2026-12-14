package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	// ErrDocumentScanPageTooSmall reports a positive page budget that cannot
	// hold even one key/document pair. Retrying with the returned cursor would
	// make no progress, so the scan fails instead of looping.
	ErrDocumentScanPageTooSmall = errors.New("vibedb: document scan page cannot hold its next row")
	errDocumentScanPageFull     = errors.New("vibedb: document scan page is full")
)

// ScanDocumentsAfter visits a bounded page of canonical documents in native
// primary-key order, starting strictly after the supplied cursor. It seeks the
// durable primary graph directly and returns an owned resume key. Complete is
// true only when the captured snapshot has no later row.
func (s *Session) ScanDocumentsAfter(
	ctx context.Context,
	relation string,
	after []byte,
	maxRows int,
	maxBytes int64,
	visit func(key, document []byte) error,
) (next []byte, complete bool, err error) {
	if err := s.ready(ctx); err != nil {
		return nil, false, err
	}
	if s.state != SessionIdle || s.conn.tx != nil {
		return nil, false, s.fail(ErrTransactionActive)
	}
	if relation == "" || maxRows <= 0 || maxBytes <= 0 || visit == nil {
		return nil, false, s.fail(errors.New("vibedb: invalid bounded document scan"))
	}
	d := s.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, false, s.fail(err)
	}
	if d.closed {
		d.mu.Unlock()
		return nil, false, s.fail(sqldriver.ErrBadConn)
	}
	if err := d.settleCatalogLocked(); err != nil {
		d.mu.Unlock()
		return nil, false, s.fail(err)
	}
	t, ok := d.tables[relation]
	if !ok {
		d.mu.Unlock()
		return nil, false, s.fail(fmt.Errorf("%w: %q", ErrTableNotFound, relation))
	}
	if t.collection == nil {
		d.mu.Unlock()
		return nil, true, nil
	}
	snapshot, err := t.collection.Snapshot()
	d.mu.Unlock()
	if err != nil {
		return nil, false, s.fail(err)
	}
	defer func() {
		err = errors.Join(err, snapshot.Close())
		if err != nil {
			err = s.fail(err)
		}
	}()
	ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	rows := 0
	var retained int64
	err = snapshot.RangeAfterRaw(after, func(key, document []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		rowBytes := int64(len(key) + len(document))
		if rows >= maxRows || rowBytes > maxBytes-retained {
			if rows == 0 {
				return ErrDocumentScanPageTooSmall
			}
			return errDocumentScanPageFull
		}
		if err := visit(key, document); err != nil {
			return err
		}
		next = append(next[:0], key...)
		rows++
		retained += rowBytes
		return nil
	})
	if errors.Is(err, errDocumentScanPageFull) {
		return next, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return next, true, nil
}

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
	if err := p.session.ready(ctx); err != nil {
		return p.fail(err)
	}
	if p.session.state != SessionIdle || p.session.conn.tx != nil {
		return p.fail(ErrTransactionActive)
	}
	if err := p.statement.checkArgumentCount(len(values)); err != nil {
		return p.fail(err)
	}
	args, err := p.session.conn.runtimeValuesOrdered(p.statement.paramKinds, p.statement.paramOrder, p.statement.NumInput(), values)
	if err != nil {
		return p.fail(err)
	}
	scope, err := p.session.conn.beginContextCancellation(ctx)
	if err != nil {
		clear(args)
		return p.fail(err)
	}
	err = p.statement.captureMutationInto(ctx, args, visit)
	err = scope.finish(err)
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
	if err := p.session.ready(ctx); err != nil {
		return p.fail(err)
	}
	if p.session.state != SessionIdle || p.session.conn.tx != nil {
		return p.fail(ErrTransactionActive)
	}
	if err := p.statement.checkArgumentCount(len(values)); err != nil {
		return p.fail(err)
	}
	args, err := p.session.conn.runtimeValuesOrdered(
		p.statement.paramKinds, p.statement.paramOrder, p.statement.NumInput(), values,
	)
	if err != nil {
		return p.fail(err)
	}
	scope, err := p.session.conn.beginContextCancellation(ctx)
	if err != nil {
		clear(args)
		return p.fail(err)
	}
	err = p.statement.captureMutationImagesInto(ctx, args, visit)
	err = scope.finish(err)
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
	s.canonicalizeTimestampArgs(args)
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
	t, ok := d.tables[s.mutation.Collection()]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, s.mutation.Collection())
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
				s.mutation.Collection(), t.meta, assignments,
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
				ctx, s.mutation, jf, args, t, assignments, limits, false,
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
					limits.MaxBatchBytes, s.mutation.Collection(), durable.ErrBatchTooLarge,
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
	s.canonicalizeTimestampArgs(args)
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
	t, ok := d.tables[s.mutation.Collection()]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, s.mutation.Collection())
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
				s.mutation.Collection(), t.meta, assignments,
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
					ctx, s.mutation, jf, args, t, assignments, limits, true,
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
			"vibedb: selected mutation capture keys have no materialized collection",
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
				replacement, materializeErr := materializeColumnAssignmentsWithMeta(
					s.mutation, &s.conn.exec, scratch, assignments, args,
					limits.MaxDocumentBytes, t.meta, &s.conn.seqSession,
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
				if err := validateCheckConstraints(t.meta, replacement); err != nil {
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
						limits.MaxBatchBytes, s.mutation.Collection(),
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
			if err := validateTableUniquePostimages(
				ctx, t, postimages, keys,
			); err != nil {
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

// ValidatePrimaryDocumentDigests compares a bounded, sorted primary-key set
// with the documents visible in the active serializable transaction. Exact
// point dependencies are retained through commit, closing the capture-to-apply
// race without copying full documents into the distributed transaction log.
func (s *Session) ValidatePrimaryDocumentDigests(
	ctx context.Context,
	relation string,
	primaryPath []byte,
	keys [][]byte,
	digests [][sha256.Size]byte,
) error {
	return s.validatePrimaryDocumentDigests(
		ctx, relation, primaryPath, keys, digests, true,
	)
}

// CheckPrimaryDocumentDigests retains the same serializable point
// dependencies as ValidatePrimaryDocumentDigests without arming a following
// SQL mutation guard. Online backfill uses it as the base target of a
// compare-and-put transaction.
func (s *Session) CheckPrimaryDocumentDigests(
	ctx context.Context,
	relation string,
	primaryPath []byte,
	keys [][]byte,
	digests [][sha256.Size]byte,
) error {
	return s.validatePrimaryDocumentDigests(
		ctx, relation, primaryPath, keys, digests, false,
	)
}

func (s *Session) validatePrimaryDocumentDigests(
	ctx context.Context,
	relation string,
	primaryPath []byte,
	keys [][]byte,
	digests [][sha256.Size]byte,
	installGuard bool,
) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return s.fail(ErrNoTransaction)
	}
	tx := s.conn.tx
	if tx.readOnly {
		return s.fail(ErrReadOnlyTransaction)
	}
	state := tx.tables[relation]
	if state == nil {
		return s.fail(fmt.Errorf("%w: %q", ErrTableNotFound, relation))
	}
	if relation == "" || len(primaryPath) == 0 ||
		!primaryPathBytesMatchTable(primaryPath, state.primaryKey, state.primaryKeys) ||
		len(keys) != len(digests) || tx.primaryMutationGuard != nil {
		return s.fail(ErrDistributedTransactionConflict)
	}
	var guard *primaryMutationGuard
	if installGuard {
		guard = &primaryMutationGuard{relation: relation, keys: make([]string, len(keys))}
	}
	scratch := s.conn.pointRaw[:0]
	defer func() { s.conn.pointRaw = scratch[:0] }()
	previous := ""
	for i := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			return s.fail(err)
		}
		if len(keys[i]) == 0 || len(keys[i]) > state.limits.MaxKeyBytes {
			return s.fail(ErrDistributedTransactionConflict)
		}
		key := byteview.String(keys[i])
		if i != 0 && previous >= key {
			return s.fail(ErrDistributedTransactionConflict)
		}
		previous = key
		if installGuard {
			guard.keys[i] = key
		}
		tx.trackSerializablePointRead(state, key)
		var found bool
		var err error
		scratch, found, err = state.appendRaw(scratch[:0], key)
		if err != nil {
			return s.fail(err)
		}
		if installGuard && digests[i] == ([sha256.Size]byte{}) {
			// Absent-key precondition (INSERT ON CONFLICT with global indexes):
			// the key must NOT exist at commit time.
			if found {
				return s.fail(ErrDistributedTransactionConflict)
			}
			continue
		}
		if !found {
			return s.fail(ErrDistributedTransactionConflict)
		}
		if sha256.Sum256(scratch) != digests[i] {
			// Whole-document transaction overlays retain the caller's valid JSON
			// spelling until durable apply canonicalizes it. Captured postimages
			// already describe those canonical durable bytes, so preserve the
			// ordinary raw hash fast path and normalize only a mismatch.
			canonical, canonicalErr := canonicalMutationCapturePostimage(
				scratch, state.limits.MaxDocumentBytes,
			)
			if canonicalErr != nil || sha256.Sum256(canonical) != digests[i] {
				return s.fail(ErrDistributedTransactionConflict)
			}
		}
	}
	if installGuard {
		tx.primaryMutationGuard = guard
	}
	return nil
}

// captureInsertConflictImagesLocked evaluates an INSERT ... ON CONFLICT
// statement against a read-only snapshot of t and visits (key, before, after)
// for every candidate row without mutating t:
//   - Absent row (insert branch): before=nil, after=canonicalNewDoc
//   - Conflict + DO NOTHING (or DO UPDATE WHERE false): before=oldDoc, after=oldDoc
//     (exact no-op with full before+after preconditions so a concurrent DELETE
//     between capture and commit aborts cleanly instead of drifting global indexes)
//   - Conflict + DO UPDATE: before=oldDoc, after=canonicalUpdatedDoc
func (s *stmt) captureInsertConflictImagesLocked(
	ctx context.Context,
	args []any,
	t *table,
	limits durable.Options,
	visit func(key, before, after []byte) error,
) error {
	statement := s.mutation
	tree := statement.Tree().Insert
	if tree == nil || !tree.HasConflictAction() {
		return errors.New("vibedb: mutation image capture requires INSERT ON CONFLICT")
	}
	if tree.Source != nil {
		return sqlast.NewFeatureNotSupportedError(
			statement.SQL(), tree.SourcePos,
			"mutation image capture does not support INSERT ... SELECT with ON CONFLICT",
		)
	}
	c := s.conn
	targetUniqueIdx, err := resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
	if err != nil {
		return err
	}
	if targetUniqueIdx != nil {
		return s.captureUniqueInsertConflictImagesLocked(ctx, args, t, targetUniqueIdx, limits, visit)
	}
	conflictUpdate := tree.OnConflictUpdate
	if conflictUpdate != nil {
		if err := validateUpsertConflictAction(
			tree.Table, mutationTargetRelation(tree.Table, tree.Alias),
			t.meta, conflictUpdate,
		); err != nil {
			return err
		}
		if err := validateColumnAssignmentBindings(conflictUpdate.Assignments, args); err != nil {
			return err
		}
		if err := statement.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return err
		}
	}

	candidates := make([]seedDocument, 0, len(tree.Rows))
	var seen map[string]struct{}
	if len(tree.Rows) > 1 {
		seen = make(map[string]struct{}, len(tree.Rows))
	}
	candidateBytes := 0
	for i := range tree.Rows {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		document, key, err := resolveInsertRow(
			statement, tree, &tree.Rows[i], args,
			t.meta, t.primary, limits, &c.seqSession,
		)
		if err == nil && len(t.primaries) > 1 {
			key, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
		}
		if err != nil {
			return err
		}
		if err := validateDocument(t.schema, document, limits.MaxDocumentBytes, &c.insertTape); err != nil {
			return err
		}
		if err := validateCheckConstraints(t.meta, document); err != nil {
			return err
		}
		if _, duplicate := seen[key]; duplicate {
			if tree.OnConflictDoNothing {
				continue
			}
			return fmt.Errorf(
				"%w: candidate key %q appears twice in one VALUES batch",
				ErrUpsertCardinality, key,
			)
		}
		if seen != nil {
			seen[key] = struct{}{}
		}
		if len(key) > limits.MaxBatchBytes-candidateBytes ||
			len(document) > limits.MaxBatchBytes-candidateBytes-len(key) {
			return fmt.Errorf(
				"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
		candidateBytes += len(key) + len(document)
		candidates = append(candidates, seedDocument{key: key, document: document})
	}
	if err := c.routeInsertSeeds(tree.Table, candidates); err != nil {
		return err
	}

	type capturedConflictRow struct {
		key    []byte
		before []byte
		after  []byte
	}
	captured := make([]capturedConflictRow, 0, len(candidates))

	var snapshot *durable.Snapshot
	if t.collection != nil {
		var err error
		snapshot, err = t.collection.Snapshot()
		if err != nil {
			return err
		}
		defer snapshot.Close()
	}
	scratch := c.pointRaw[:0]
	defer func() { c.pointRaw = scratch[:0] }()

	for i := range candidates {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		cand := candidates[i]
		var found bool
		if snapshot != nil {
			var err error
			scratch, found, err = snapshot.AppendRaw(scratch[:0], []byte(cand.key))
			if err != nil {
				return err
			}
		}
		if !found {
			canonAfter, err := canonicalMutationCapturePostimage(cand.document, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			captured = append(captured, capturedConflictRow{
				key:    []byte(cand.key),
				before: nil,
				after:  canonAfter,
			})
			continue
		}
		beforeCopy := append([]byte(nil), scratch...)
		if tree.OnConflictDoNothing {
			captured = append(captured, capturedConflictRow{
				key:    []byte(cand.key),
				before: beforeCopy,
				after:  beforeCopy,
			})
			continue
		}
		finalDoc, matched, err := materializeConflictUpdate(
			statement, &c.exec, scratch, cand.document, args, limits.MaxDocumentBytes,
		)
		if err != nil {
			return err
		}
		if !matched {
			captured = append(captured, capturedConflictRow{
				key:    []byte(cand.key),
				before: beforeCopy,
				after:  beforeCopy,
			})
			continue
		}
		finalDoc, err = applyUpdateAssignmentDefaults(finalDoc, conflictUpdate.Assignments, t.meta, limits.MaxDocumentBytes, &c.seqSession)
		if err != nil {
			return err
		}
		finalDoc, err = applyGeneratedColumns(finalDoc, t.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return err
		}
		if err := validateDocument(t.schema, finalDoc, limits.MaxDocumentBytes, &c.insertTape); err != nil {
			return err
		}
		if err := validateCheckConstraints(t.meta, finalDoc); err != nil {
			return err
		}
		if err := c.checkUpsertShardKeyImmutable(tree.Table, scratch, finalDoc); err != nil {
			return err
		}
		if !isSyntheticRowID(t.meta.PrimaryKey) {
			newKey, err := documentKey(finalDoc, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
			if err == nil && len(t.primaries) > 1 {
				newKey, err = tableDocumentKey(t, finalDoc, limits.MaxKeyBytes)
			}
			if err != nil {
				return err
			}
			if newKey != cand.key {
				return fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, newKey, cand.key,
				)
			}
		}
		canonAfter, err := canonicalMutationCapturePostimage(finalDoc, limits.MaxDocumentBytes)
		if err != nil {
			return err
		}
		captured = append(captured, capturedConflictRow{
			key:    []byte(cand.key),
			before: beforeCopy,
			after:  canonAfter,
		})
	}
	for i := range captured {
		if err := visit(captured[i].key, captured[i].before, captured[i].after); err != nil {
			return err
		}
	}
	return nil
}

func primaryPathBytesMatchTable(encoded []byte, primaryKey string, primaryKeys []string) bool {
	if len(primaryKeys) <= 1 {
		return bytes.Equal(encoded, byteview.Bytes(primaryKey))
	}
	offset := 0
	for i, pk := range primaryKeys {
		if i != 0 {
			if offset >= len(encoded) || encoded[offset] != 0 {
				return false
			}
			offset++
		}
		if len(encoded)-offset < len(pk) || !bytes.Equal(encoded[offset:offset+len(pk)], byteview.Bytes(pk)) {
			return false
		}
		offset += len(pk)
	}
	return offset == len(encoded)
}
