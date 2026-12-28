package gateway

import (
	"bytes"
	"crypto/sha256"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Each statement accumulates foreign-key checks across all of its inputs.
// Route scratch and admission totals are shared by the whole transaction.
type replicatedSQLStatementPlan struct {
	*replicatedSQLPlanner
	statement                         *replicatedSQLBoundStatement
	mapper                            *distribution.NativeMapper
	hasOutgoingFKs, hasReferencingFKs bool
	fkCheckDocs                       [][]byte
	parentUpdates                     []parentUpdateDocs
	deletedTuples                     [][]distribution.Scalar
	deletedDocs                       [][]byte
}

// A row keeps the resolved route only until appendMutation copies it into
// a target. The key, value and compare digest belong to the result.
type replicatedSQLRow struct {
	route          ReplicatedRoute
	target         distribution.Target
	bucket         distribution.VirtualBucket
	mutation       replication.Mutation
	oldDocument    []byte
	missingPartial bool
}

func (p *replicatedSQLPlanner) lower() error {
	statements := p.ws.statements
	p.returning = len(statements) == 1 && statements[0].prepared.statement.ReturnsRows()
	count := 0
	for i := range statements {
		n, err := statements[i].mutationInputCount(p.returning)
		if err != nil {
			return err
		}
		if uint64(n) > p.profile.MaxTransactionMutations-uint64(count) {
			return ErrTransactionMutationLimit
		}
		statements[i].inputCount = n
		count += n
	}
	if count == 0 {
		return nil
	}
	p.reserve(count)
	for i := range statements {
		stmt := &statements[i]
		s := replicatedSQLStatementPlan{
			replicatedSQLPlanner: p, statement: stmt,
			hasOutgoingFKs:    len(p.snapshot.declaredTableConstraints(stmt.profile.Table).ForeignKeys()) != 0,
			hasReferencingFKs: len(p.snapshot.referencingForeignKeys(stmt.profile.Table)) != 0,
		}
		for ordinal := 0; ordinal < s.statement.inputCount; ordinal++ {
			if err := s.lowerRow(ordinal); err != nil {
				return err
			}
		}
		if err := s.validateForeignKeys(); err != nil {
			return err
		}
	}
	return p.finishTargets()
}

// Size the vectors from the bounded base count before adding index effects.
func (p *replicatedSQLPlanner) reserve(count int) {
	p.targets = make([]ReplicatedTransactionTarget, 0, min(count, 8))
	p.ws.identities = slices.Grow(p.ws.identities[:0], min(count, 256))
	p.keyArena = make([]byte, 0, min(count, 256)*32)
	p.mutationHint = min(count, replicatedstate.MaxDistinctMutations)
	p.storage = make([]replicatedSQLTargetStorage, min(count, 4))
}

func (s *replicatedSQLStatementPlan) lowerRow(ordinal int) error {
	statement := s.statement
	tuple, document, kind, err := statement.mutationInput(ordinal)
	if err != nil {
		return err
	}
	var row replicatedSQLRow
	row.mutation = replication.Mutation{Kind: kind, Value: document}
	if err := s.routeRow(&row, tuple.slice()); err != nil {
		return err
	}
	if kind == replication.MutationPutPresent {
		if err := s.prepareUpdate(&row); err != nil {
			return err
		}
	}
	s.collectForeignKeys(&row, tuple.slice())
	if kind == replication.MutationPutConflict {
		row.mutation.Value, err = replication.AppendConflictValue(nil, document, statement.conflictProgram)
		if err != nil {
			return err
		}
	}
	indexStart := len(statement.bound.globalIndexes)
	if !row.missingPartial && len(statement.prepared.writeGlobalIndexes) != 0 &&
		(statement.bound.kind == sqlast.KindUpdate || statement.bound.kind == sqlast.KindDelete) {
		if err := s.captureIndexes(&row); err != nil {
			return err
		}
		indexStart = 0
	}
	row.guardUpdate()
	if s.returning {
		if err := s.prepareReturning(&row); err != nil {
			return err
		}
	}
	indexEnd := len(statement.bound.globalIndexes)
	if statement.bound.kind == sqlast.KindInsert {
		indexStart, indexEnd = statement.globalIndexRange(ordinal)
	}
	if row.mutation.Kind.StoresRow() {
		rules := s.snapshot.declaredTableConstraints(statement.bound.table)
		if rules.ReadsClock() || row.mutation.Kind == replication.MutationPutConflict && rules.ConflictReadsClock() {
			times := statementTimes(s.ctx)
			row.mutation.Times = &times
		}
	}
	scope := distributedtxn.IntentScope{Start: uint32(row.bucket), End: uint32(row.bucket) + 1}
	if err := s.appendMutation(row.route, statement.bound.spec.EffectiveBucketBits(), scope,
		statement.profile.Relation, row.mutation, s.mutationHint, "", ""); err != nil {
		return err
	}
	return s.appendIndexes(indexStart, indexEnd)
}

func (s *replicatedSQLStatementPlan) routeRow(row *replicatedSQLRow, tuple []distribution.Scalar) error {
	statement := s.statement
	kind, document := row.mutation.Kind, row.mutation.Value
	var encodedKey [replication.MaxMutationKeyBytes]byte
	key, ok := appendReplicatedSQLTupleKey(encodedKey[:0], tuple)
	if !ok || len(key) == 0 || len(key) > int(statement.profile.MaxKeyBytes) {
		return ErrReplicatedSQLTransactionUnsupported
	}
	if kind == replication.MutationPutPresent && len(document) != 0 {
		if keyErr := checkReplicatedSQLDocumentKey(document, statement.profile.PrimaryKeys, key); keyErr != nil {
			return keyErr
		}
	}
	if len(document) > int(statement.profile.MaxDocumentBytes) {
		return ErrTransactionByteLimit
	}
	if s.mapper == nil {
		s.mapper = distribution.NewNativeMapperWithBucketBits(
			statement.bound.spec.Arity, statement.bound.spec.EffectiveBucketBits(),
		)
	}
	point, pointErr := s.mapper.PointFor(tuple)
	if pointErr != nil {
		return ErrReplicatedSQLTransactionUnsupported
	}
	target, targetOK := statement.bound.manifest.ResolvePointTarget(point)
	if !targetOK {
		return ErrReplicatedSQLTransactionUnsupported
	}
	bits := statement.bound.spec.EffectiveBucketBits()
	bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
	owner, ownerOK := statement.bound.manifest.ResolveVirtualBucket(bucket, bits)
	if !bucketOK || !ownerOK || owner.Shard != target.Shard ||
		owner.AllocationGeneration != target.AllocationGeneration {
		return ErrReplicatedSQLTransactionUnsupported
	}

	row.target, row.bucket = target, bucket
	start := len(s.keyArena)
	s.keyArena = append(s.keyArena, key...)
	row.mutation.Key = s.keyArena[start:len(s.keyArena):len(s.keyArena)]
	table := byteview.Bytes(statement.bound.table)
	if s.prep.table == nil || !bytes.Equal(s.prep.table, table) {
		fresh, ok := s.snapshot.replicatedTableResolvePrepFor(table)
		if !ok {
			return ErrReplicatedSQLTransactionUnsupported
		}
		s.prep, s.lastRoute, s.haveRoute = fresh, ReplicatedRoute{}, false
	}
	resolved, ok := s.snapshot.resolveReplicatedTableKeyPrepared(
		&s.prep, row.mutation.Key, s.ws.keyScalar[:0], s.ws.replicaScratch[:0],
		false, s.lastRoute, s.haveRoute,
	)
	if !ok || resolved.Profile.Relation != statement.profile.Relation {
		return ErrReplicatedSQLTransactionUnsupported
	}
	row.route = resolved.Route
	s.lastRoute, s.haveRoute = resolved.Route, true
	return nil
}

func (s *replicatedSQLStatementPlan) collectForeignKeys(row *replicatedSQLRow, tuple []distribution.Scalar) {
	statement := s.statement
	document, oldDocument := row.mutation.Value, row.oldDocument
	if row.mutation.Kind == replication.MutationPutPresent && !row.missingPartial {
		if s.hasOutgoingFKs {
			s.fkCheckDocs = append(s.fkCheckDocs, document)
		}
		if s.hasReferencingFKs && len(oldDocument) > 0 {
			s.parentUpdates = append(s.parentUpdates, parentUpdateDocs{oldDoc: oldDocument, newDoc: document})
		}
	}
	if statement.bound.kind == sqlast.KindInsert && len(document) > 0 && s.hasOutgoingFKs {
		s.fkCheckDocs = append(s.fkCheckDocs, document)
	}
	if statement.bound.kind == sqlast.KindDelete && s.hasReferencingFKs {
		rowTuple := make([]distribution.Scalar, len(tuple))
		copy(rowTuple, tuple)
		s.deletedTuples = append(s.deletedTuples, rowTuple)
		if len(oldDocument) > 0 {
			s.deletedDocs = append(s.deletedDocs, oldDocument)
		}
	}

}

func (s *replicatedSQLStatementPlan) validateForeignKeys() error {
	statement := s.statement
	if len(s.fkCheckDocs) > 0 {
		if fkErr := s.executor.validateClusterForeignKeysAutocommit(s.ctx, s.snapshot, s.data, statement.profile.Table, s.fkCheckDocs, s.profile); fkErr != nil {
			return fkErr
		}
	}
	if len(s.parentUpdates) > 0 {
		if fkErr := s.executor.validateClusterForeignKeysOnUpdateAutocommit(s.ctx, s.snapshot, s.data, statement.profile.Table, s.parentUpdates, s.profile); fkErr != nil {
			return fkErr
		}
	}
	if len(s.deletedTuples) > 0 {
		if fkErr := s.executor.validateClusterForeignKeysOnDeleteAutocommit(s.ctx, s.snapshot, s.data, statement.profile.Table, s.deletedTuples, s.deletedDocs, s.profile); fkErr != nil {
			return fkErr
		}
	}

	return nil
}

func (s *replicatedSQLStatementPlan) prepareUpdate(row *replicatedSQLRow) error {
	stmt := s.statement
	partial := len(stmt.bound.updateAssignments) != 0
	document := row.mutation.Value
	constraints := s.snapshot.declaredTableConstraints(stmt.profile.Table)
	maxBytes := int(stmt.profile.MaxDocumentBytes)
	var err error
	if partial {
		var found bool
		row.oldDocument, found, err = s.data.readSQLDocument(s.ctx, row.route, stmt.profile, row.mutation.Key, s.preimageMode)
		if s.preimageMode == replicatedSQLCommittedLeaderPreimage {
			s.committedPreimageRead = err == nil
		}
		if err != nil {
			return err
		}
		if !found {
			if s.preimageMode == replicatedSQLCommittedLeaderPreimage {
				return errPreparedDirectFallback
			}
			// Retain a participant for a provable zero-row ledger result. Apply
			// checks PutPresent before validation and never publishes this value.
			document, row.missingPartial = []byte("{}"), true
		} else {
			if err = constraints.ValidateUpdateAssignments(stmt.bound.updateAssignments); err != nil {
				return err
			}
			env := sqlExprEnv(s.ctx, s.executor.clusterIDGen())
			if stmt.assignmentExpression != nil {
				document, err = sqldriver.MaterializePreparedUpdateAssignmentsWithDefaults(
					stmt.assignmentExpression, stmt.updateExec, row.oldDocument, stmt.bound.updateArgs,
					maxBytes, constraints, env,
				)
			} else {
				document, err = sqldriver.ApplyColumnAssignmentsWithDefaults(
					row.oldDocument, stmt.bound.updateAssignments, stmt.bound.updateArgs, maxBytes, constraints, env,
				)
			}
			if err != nil {
				return err
			}
		}
	}
	if partial || len(document) != 0 && constraints.HasGenerated() {
		if !row.missingPartial {
			if constraints.HasGenerated() {
				document, err = constraints.ApplyGenerated(document, maxBytes)
				if err != nil {
					return err
				}
			}
			if stmt.assignmentExpression != nil || constraints.HasGenerated() || constraints.HasDefaults() {
				document, err = vibejson.AppendCanonicalize(nil, document)
				if err != nil {
					return err
				}
			}
		}
		if len(document) > maxBytes {
			return ErrTransactionByteLimit
		}
		stmt.bound.updateDoc = document
		row.mutation.Value = document
	}
	if !partial && s.hasReferencingFKs {
		var found bool
		row.oldDocument, found, err = s.data.readSQLDocument(s.ctx, row.route, stmt.profile, row.mutation.Key, replicatedSQLLinearizablePreimage)
		if err != nil {
			return err
		}
		if !found {
			row.mutation.Value, row.missingPartial = []byte("{}"), true
		}
	}
	if row.missingPartial {
		return nil
	}
	return checkReplicatedSQLDocumentKey(row.mutation.Value, stmt.profile.PrimaryKeys, row.mutation.Key)
}

func (s *replicatedSQLStatementPlan) captureIndexes(row *replicatedSQLRow) error {
	stmt := s.statement
	if row.oldDocument == nil {
		var err error
		row.oldDocument, err = s.data.readSQLIndexedDocument(s.ctx, row.route, stmt.profile, row.mutation.Key)
		if err != nil {
			return err
		}
	}
	postimage := shardservice.Cell{Null: true}
	if stmt.bound.kind == sqlast.KindUpdate {
		postimage = shardservice.Cell{Bytes: row.mutation.Value}
	}
	capture := [][]shardservice.Cell{{{Bytes: row.mutation.Key}, {Bytes: row.oldDocument}, postimage}}
	if err := stmt.prepared.bindGlobalIndexCapture(stmt.bound, row.target, capture); err != nil {
		return err
	}
	row.guardPreimage()
	if row.mutation.ExpectedValueDigest == (replication.Digest{}) {
		return ErrReplicatedSQLTransactionUnsupported
	}
	return nil
}

func (r *replicatedSQLRow) guardPreimage() {
	r.mutation.ExpectedValueLength = uint64(len(r.oldDocument))
	r.mutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(r.oldDocument))
	if r.mutation.Kind == replication.MutationDelete {
		r.mutation.Kind = replication.MutationDeleteDigestEqual
	} else {
		r.mutation.Kind = replication.MutationPutDigestEqual
	}
}

func (r *replicatedSQLRow) guardUpdate() {
	if !r.missingPartial && len(r.oldDocument) != 0 && r.mutation.Kind == replication.MutationPutPresent {
		r.guardPreimage()
	}
}

func (s *replicatedSQLStatementPlan) prepareReturning(row *replicatedSQLRow) error {
	stmt := s.statement
	document := row.mutation.Value
	switch stmt.bound.kind {
	case sqlast.KindUpdate:
		if row.mutation.Kind == replication.MutationJSONInt64Delta {
			// The replica evaluates the delta and returns its canonical post-image.
			row.mutation.ReturnDoc, s.needsReturnDocs = true, true
			return nil
		}
		if len(stmt.bound.updateAssignments) == 0 && row.oldDocument == nil {
			old, found, err := s.data.readSQLDocument(s.ctx, row.route, stmt.profile, row.mutation.Key, replicatedSQLLinearizablePreimage)
			if err != nil || !found {
				return err
			}
			row.oldDocument = old
			row.guardUpdate()
		}
		if row.missingPartial {
			return nil
		}
	case sqlast.KindDelete:
		if row.oldDocument == nil {
			if s.preimageMode == replicatedSQLCommittedLeaderPreimage && len(stmt.prepared.writeGlobalIndexes) == 0 &&
				!s.hasReferencingFKs && s.statement.inputCount == 1 {
				// The replica returns the pre-image in the same consensus round.
				row.mutation.ReturnDoc, s.needsReturnDocs = true, true
				return nil
			}
			old, found, err := s.data.readSQLDocument(s.ctx, row.route, stmt.profile, row.mutation.Key, replicatedSQLLinearizablePreimage)
			if err != nil || !found {
				return err
			}
			row.oldDocument = old
			row.guardPreimage()
		}
		document = row.oldDocument
	}
	s.returningDocs = append(s.returningDocs, bytes.Clone(document))
	return nil
}

func (s *replicatedSQLStatementPlan) appendIndexes(indexStart, indexEnd int) error {
	statement := s.statement
	for indexOrdinal := indexStart; indexOrdinal < indexEnd; indexOrdinal++ {
		index := &statement.bound.globalIndexes[indexOrdinal]
		indexRoute, indexProfile, routeErr := s.snapshot.resolveReplicatedSQLGlobalIndex(index)
		if routeErr != nil {
			return routeErr
		}
		entryKey := statement.bound.globalIndexArena[index.entryStart:index.entryEnd:index.entryEnd]
		locator := statement.bound.globalIndexArena[index.valueStart:index.valueEnd:index.valueEnd]
		indexMutation := replication.Mutation{
			Kind: replication.MutationPutAbsentOrEqual, Key: entryKey, Value: locator,
		}
		if index.kind == shardservice.MutationGlobalIndexDelete &&
			indexOrdinal+1 < indexEnd {
			next := &statement.bound.globalIndexes[indexOrdinal+1]
			nextKey := statement.bound.globalIndexArena[next.entryStart:next.entryEnd:next.entryEnd]
			if index.sameTarget(next) &&
				next.kind == shardservice.MutationGlobalIndexPut &&
				bytes.Equal(entryKey, nextKey) {
				nextLocator := statement.bound.globalIndexArena[next.valueStart:next.valueEnd:next.valueEnd]
				if len(nextLocator) == 0 || len(nextLocator) > int(indexProfile.MaxDocumentBytes) {
					return ErrTransactionByteLimit
				}
				indexMutation.Kind = replication.MutationPutDigestEqual
				indexMutation.Value = nextLocator
				indexMutation.ExpectedValueLength = uint64(len(locator))
				indexMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(locator))
				indexOrdinal++
			}
		}
		if len(entryKey) == 0 || len(entryKey) > int(indexProfile.MaxKeyBytes) ||
			len(locator) == 0 || len(locator) > int(indexProfile.MaxDocumentBytes) {
			return ErrTransactionByteLimit
		}
		if index.kind == shardservice.MutationGlobalIndexDelete {
			if indexMutation.Kind != replication.MutationPutDigestEqual {
				indexMutation.Kind = replication.MutationDeleteDigestEqual
				indexMutation.Value = nil
				indexMutation.ExpectedValueLength = uint64(len(locator))
				indexMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(locator))
			}
		} else if index.kind != shardservice.MutationGlobalIndexPut {
			return ErrReplicatedSQLTransactionUnsupported
		}
		if (indexMutation.Kind == replication.MutationDeleteDigestEqual ||
			indexMutation.Kind == replication.MutationPutDigestEqual) &&
			indexMutation.ExpectedValueDigest == (replication.Digest{}) {
			return ErrReplicatedSQLTransactionUnsupported
		}
		uniqueIndex := ""
		if index.metadata.Flags&IndexUnique != 0 {
			uniqueIndex = index.metadata.Name
		}

		if err := s.appendMutation(indexRoute, index.bucketBits, index.scope,
			indexProfile.Relation, indexMutation, 1, index.metadata.Table, uniqueIndex); err != nil {
			return err
		}
	}
	return nil
}
