//go:build !norepl

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// ReplicatedSchemaDDLTarget is an unpublished, certified schema successor.
// The coordinator must retain Catalog and SourceApplied in its operation
// journal before preparing the existing replicated schema rollout. Building
// this artifact alone never authorizes activation or changes serving data.
type ReplicatedSchemaDDLTarget struct {
	Catalog []byte
	Proof   ReplicatedSchemaTargetProof
	NoOp    bool
}

// ValidateReplicatedSchemaDDLTarget checks a detached build receipt. It does
// not open images or grant serving authority; prepare still verifies the files.
func ValidateReplicatedSchemaDDLTarget(target ReplicatedSchemaDDLTarget, applied, sourceSchema uint64) error {
	if applied == 0 || sourceSchema == 0 || sourceSchema == ^uint64(0) {
		return ErrReplicatedSchemaCatalogImage
	}
	if target.NoOp {
		if len(target.Catalog) != 0 || target.Proof != (ReplicatedSchemaTargetProof{}) {
			return ErrReplicatedSchemaCatalogImage
		}
		return nil
	}
	image, err := ValidateReplicatedSchemaCatalogImage(target.Catalog)
	proof := target.Proof
	if err != nil || image.SchemaGeneration != sourceSchema+1 || proof.Catalog != image ||
		proof.SourceApplied != applied || proof.Membership != (durable.CheckpointMembershipWitness{}) ||
		proof.ApplyContract == ([32]byte{}) || proof.Relations.Witness == ([32]byte{}) ||
		proof.Witness != replicatedSchemaTargetProofDigest(proof) {
		return errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	return nil
}

// BuildReplicatedSchemaDDLTarget builds CREATE/DROP INDEX and TRUNCATE images
// from one exact data cut. The caller must first fence new distributed writes
// and obtain expectedApplied from a quorum barrier. A concurrent publication
// causes a conflict, never a target that silently omits an acknowledged write.
// This is a maintenance/offline primitive, NOT an online DDL implementation.
// Do not expose it as online SQL by holding a route gate across the build.
// An online coordinator must reconcile writes made after its snapshot before
// certifying the target, and bound the final cutover independently of row count.
//
// All row work is outside the serving catalog lock. Only one bounded batch of
// documents is retained; every relation gets a fresh physical identity, while
// the WAL, member, logical relation IDs, retry state and capture storage stay
// unchanged. The returned files belong to the rollout operation, not a local
// DDL commit. ALTER and DROP TABLE require their own schema/namespace lowering.
func (a *ReplicatedApply) BuildReplicatedSchemaDDLTarget(
	ctx context.Context, expectedApplied uint64, text string,
) (ReplicatedSchemaDDLTarget, error) {
	return a.buildReplicatedSchemaDDLTarget(ctx, expectedApplied, text, nil)
}

func (a *ReplicatedApply) buildReplicatedSchemaDDLTarget(
	ctx context.Context, expectedApplied uint64, text string, reserve func(*catalogFile) error,
) (result ReplicatedSchemaDDLTarget, resultErr error) {
	return a.buildReplicatedSchemaDDLImage(ctx, expectedApplied, text, reserve, nil)
}

type schemaDDLOnlineCopy struct {
	capture *schemachange.SourceCapture
	source  []byte
	cursor  schemachange.Cursor
}

func (a *ReplicatedApply) buildReplicatedSchemaDDLImage(
	ctx context.Context, expectedApplied uint64, text string, reserve func(*catalogFile) error, online *schemaDDLOnlineCopy,
) (result ReplicatedSchemaDDLTarget, resultErr error) {
	if ctx == nil || expectedApplied == 0 || a == nil || a.database == nil ||
		len(text) == 0 || len(text) > ReplicatedChildSchemaMaxBytes {
		return result, ErrReplicatedSchemaCatalogImage
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	statement, err := query.PrepareDML(text)
	if err != nil {
		return result, err
	}
	defer statement.Release()
	var cut replicatedstate.DataReadCut
	core := a.database
	core.mu.RLock()
	err = a.checkLocked()
	if err == nil {
		err = a.checkActivationBaseLocked()
	}
	if err == nil && online == nil && !a.machine.ContentUnchangedSince(expectedApplied) {
		err = ErrTransactionConflict
	}
	var raw []byte
	if err == nil {
		raw, err = appendCatalogJSON(nil, core.catalog)
	}
	if err == nil && online != nil {
		// The online copy pairs this cut with a capture cursor at the same
		// fence, so a concurrent writer's unresolved intent is not a reason to
		// fail: its release is a later captured publication that replay
		// applies. The exclusive build below keeps the conservative refusal.
		err = a.machine.CommittedDataReadCutInto(nil, expectedApplied, &cut)
	} else if err == nil {
		err = a.machine.DataReadCutInto(nil, expectedApplied, &cut)
	}
	core.mu.RUnlock()
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, cut.Close()) }()
	if online == nil && cut.Fence().Applied < expectedApplied {
		return result, ErrTransactionConflict
	}
	if online != nil {
		online.cursor, err = online.capture.CursorAt(cut.Fence())
		if err != nil || !bytes.Equal(raw, online.source) {
			return result, errors.Join(err, ErrTransactionConflict)
		}
	}
	var decoded catalogFileVibe
	if err := decodeCatalogJSON(raw, &decoded); err != nil {
		return result, err
	}
	target := catalogFile(decoded)
	var sourceRelByTable bytemap.Table[replication.RelationID]
	sourceRelByTable.Reserve(len(target.ReplicatedShardStore.Relations))
	for _, rel := range target.ReplicatedShardStore.Relations {
		sourceRelByTable.PutString(rel.Table, replication.RelationID(rel.Relation))
	}
	transform, noOp, err := target.lowerReplicatedSchemaDDLWithTransform(statement)
	defer transform.close()
	if err != nil || noOp {
		return ReplicatedSchemaDDLTarget{NoOp: noOp}, err
	}
	truncate := transform.truncate
	identity := target.ReplicatedShardStore
	if identity.RelationSchemaGeneration == ^uint64(0) || identity.Binding.Authority.SchemaGeneration == ^uint64(0) {
		return result, ErrReplicatedSchemaCatalogImage
	}
	identity.RelationSchemaGeneration++
	identity.Binding.Authority.SchemaGeneration++
	directory, err := a.ReplicatedSchemaTargetDirectory()
	if err != nil {
		return result, err
	}
	// This private catalog is only an identity allocator; it is never serving.
	staged := &database{dataDir: directory, catalog: target}
	for ordinal := range identity.Relations {
		relation := &identity.Relations[ordinal]
		storage, err := staged.newStorageIdentityLocked()
		if err != nil {
			return result, err
		}
		meta := target.Tables.get(relation.Table)
		meta.Storage, relation.Storage, meta.Materialized = storage, storage, true
	}
	target.refreshSchemaDDLTargetIdentity()
	if reserve != nil {
		if err := reserve(&target); err != nil {
			return result, err
		}
	}
	created := make([]string, 0, len(identity.Relations))
	defer func() {
		if resultErr == nil {
			return
		}
		// No membership or rollout record can refer to this failed build: its
		// catalog has not escaped the method. Remove only files we created.
		for _, path := range created {
			for _, name := range []string{durable.RecoveryJournalPath(path), path} {
				if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
					resultErr = errors.Join(resultErr, err)
				}
			}
		}
		file, err := os.Open(directory)
		if err == nil {
			err = errors.Join(file.Sync(), file.Close())
		}
		resultErr = errors.Join(resultErr, err)
	}()
	for ordinal := range identity.Relations {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		relation := &identity.Relations[ordinal]
		meta := target.Tables.get(relation.Table)
		candidate := &table{meta: meta}
		candidate.schema, err = meta.Schema.compile()
		if err != nil {
			return result, err
		}
		if err := candidate.initColumnarLayout(); err != nil {
			return result, err
		}
		path := filepath.Join(directory, relation.Storage+".vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return result, err
		}
		created = append(created, path)
		collection, err := durable.Create(file, candidate.durableOptions())
		if err == nil && !truncate {
			var sourceID replication.RelationID
			var existed bool
			if ordinal == 0 {
				sourceID, existed = 1, true
			} else {
				sourceID, existed = sourceRelByTable.GetString(relation.Table)
			}
			if existed {
				var checkMeta *tableMeta
				var rowTransform *schemaDDLTransform
				if ordinal == 0 {
					if len(meta.Checks) != 0 {
						checkMeta = meta
					}
					rowTransform = &transform
				}
				err = copyReplicatedSchemaRelation(ctx, &cut, sourceID, collection, checkMeta, rowTransform, relation.Limits.MaxDocumentBytes)
				if err == nil && ordinal == 0 && candidate.isColumnar() && (transform.seal || transform.expirePartitions) {
					_, err = collection.SealWideColumnar(nil, candidate.resolveColumnarSkipTextCols())
				}
			}
		}
		if collection != nil {
			err = errors.Join(err, collection.Close())
		}
		err = errors.Join(err, file.Close())
		if err != nil {
			return result, err
		}
	}
	raw, err = appendCatalogJSON(nil, target)
	if err != nil {
		return result, err
	}
	if online != nil {
		// A mutable shadow is not a certified rollout target. Its distinct
		// public receipt carries the snapshot cursor, never a target proof.
		d, err := online.capture.Descriptor()
		if err != nil || d.Abort != schemachange.NotAborted {
			return result, errors.Join(err, ErrTransactionConflict)
		}
		file, err := os.Open(directory)
		if err == nil {
			err = errors.Join(file.Sync(), file.Close())
		}
		return ReplicatedSchemaDDLTarget{Catalog: raw}, err
	}
	proof, err := a.certifyReplicatedSchemaTarget(raw, func(
		_ *database, _ ReplicatedShardStoreIdentity, proof *ReplicatedSchemaTargetProof,
	) error {
		proof.SourceApplied = expectedApplied
		return nil
	})
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	core.mu.RLock()
	err = a.checkLocked()
	if err == nil && !a.machine.ContentUnchangedSince(expectedApplied) {
		err = ErrTransactionConflict
	}
	core.mu.RUnlock()
	if err != nil {
		return result, err
	}
	file, err := os.Open(directory)
	if err == nil {
		err = errors.Join(file.Sync(), file.Close())
	}
	if err != nil {
		return result, err
	}
	return ReplicatedSchemaDDLTarget{Catalog: raw, Proof: proof}, nil
}

func (target *catalogFile) refreshSchemaDDLTargetIdentity() {
	identity := target.ReplicatedShardStore
	identity.RelationCount = uint16(len(identity.Relations))
	identity.UserStorage = identity.Relations[0].Storage
	meta := target.Tables.get(identity.UserTable)
	identity.Relations[0].LocalIndexDigest = replicatedLocalIndexDigest(meta.Indexes)
	identity.Relations[0].SchemaDigest = meta.replicatedDigest()
	identity.RelationManifestDigest = replicatedRelationManifestDigest(*identity)
	target.ReplicatedApply.ValidationDigest = replicatedApplyProfileDigest(*identity, target.ReplicatedApply.Placement)
}

// ReplicatedGlobalIndexDDLDirective carries coordinator-allocated global-index
// identity into shard schema target building via a leading SQL block comment.
// Because SQL lexers skip /* ... */ comments, existing schemainstall RPCs,
// digests, and crash-recovery resumes authenticate it without wire changes.
type ReplicatedGlobalIndexDDLDirective struct {
	IndexID    uint64
	Relation   string
	BucketBits uint8
}

const replicatedGlobalIndexDirectivePrefix = "/* vibedb:global_index "

// HasInternalReplicatedDDLDirective reports whether user-supplied SQL embeds
// an internal vibedb directive comment.
func HasInternalReplicatedDDLDirective(text string) bool {
	return strings.Contains(text, "/* vibedb:")
}

// FormatReplicatedGlobalIndexDDLSQL prefixes sql with a canonical internal
// global-index directive comment.
func FormatReplicatedGlobalIndexDDLSQL(text string, dir ReplicatedGlobalIndexDDLDirective) string {
	return fmt.Sprintf("%sid=%d relation=%s bucket_bits=%d */ %s",
		replicatedGlobalIndexDirectivePrefix, dir.IndexID, dir.Relation, dir.BucketBits, text)
}

// ParseReplicatedGlobalIndexDDLDirective parses a leading internal global-index
// directive comment if present.
func ParseReplicatedGlobalIndexDDLDirective(text string) (ReplicatedGlobalIndexDDLDirective, bool, error) {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, replicatedGlobalIndexDirectivePrefix) {
		return ReplicatedGlobalIndexDDLDirective{}, false, nil
	}
	end := strings.Index(trimmed, "*/")
	if end < len(replicatedGlobalIndexDirectivePrefix) {
		return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
	}
	body := strings.TrimSpace(trimmed[len(replicatedGlobalIndexDirectivePrefix):end])
	var dir ReplicatedGlobalIndexDDLDirective
	for _, field := range strings.Fields(body) {
		key, val, ok := strings.Cut(field, "=")
		if !ok || val == "" {
			return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
		}
		switch key {
		case "id":
			parsed, err := strconv.ParseUint(val, 10, 64)
			if err != nil || parsed == 0 {
				return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
			}
			dir.IndexID = parsed
		case "relation":
			if err := validateReplicatedBundleRelationName(val); err != nil {
				return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
			}
			dir.Relation = val
		case "bucket_bits":
			parsed, err := strconv.ParseUint(val, 10, 8)
			if err != nil || !distribution.ValidVirtualBucketBits(uint8(parsed)) {
				return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
			}
			dir.BucketBits = uint8(parsed)
		default:
			return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
		}
	}
	if dir.IndexID == 0 || dir.Relation == "" || !distribution.ValidVirtualBucketBits(dir.BucketBits) {
		return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
	}
	return dir, true, nil
}

// UniqueGlobalIndexRelationName derives a deterministic, valid, <=63-byte
// hidden relation name for a colocated global unique index on table.
func UniqueGlobalIndexRelationName(table, indexName string) string {
	candidate := table + "__" + indexName
	if len(candidate) <= 63 && validateReplicatedBundleRelationName(candidate) == nil {
		return candidate
	}
	sum := sha256.Sum256([]byte(table + "\x00" + indexName))
	suffix := "__" + hex.EncodeToString(sum[:4])
	maxPrefix := 63 - len(suffix)
	prefix := table
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	if prefix == "" {
		prefix = "idx"
	}
	return prefix + suffix
}

func (t *table) resolveColumnarSkipTextCols() []int {
	if t == nil || len(t.columnarCols) == 0 {
		return nil
	}
	var skipCols []int
	if t.meta != nil && t.meta.Partitioning != nil {
		for _, colName := range t.meta.Partitioning.SkipColumns {
			if idx := findColumnarColIndex(t.columnarCols, colName); idx >= 0 && t.columnarCols[idx].Type == columnbatch.TypeBytes {
				skipCols = append(skipCols, idx)
			}
		}
	}
	if len(skipCols) == 0 {
		for i := range t.columnarCols {
			if t.columnarCols[i].Type == columnbatch.TypeBytes {
				skipCols = append(skipCols, i)
			}
		}
	}
	return skipCols
}

func copyReplicatedSchemaRelation(ctx context.Context, cut *replicatedstate.DataReadCut, id replication.RelationID, target *durable.Table, checkMeta *tableMeta, transform *schemaDDLTransform, maxDocumentBytes int) error {
	snapshot, ok := cut.Relation(id)
	if !ok {
		return ErrReplicatedSchemaCatalogImage
	}
	batch := make([]seedDocument, 0, target.MaxBatchDocuments())
	batchBytes := 0
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := target.Update(func(write *durable.WriteBatch) error {
			for _, row := range batch {
				if err := write.Put([]byte(row.key), row.document); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		clear(batch)
		batch, batchBytes = batch[:0], 0
		return nil
	}
	err := snapshot.RangeDocuments(func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !cut.OwnsKey(id, key) {
			return nil
		}
		if transform != nil && transform.expirePartitions {
			expired, expErr := transform.shouldExpireDocument(value)
			if expErr != nil {
				return expErr
			}
			if expired {
				return nil
			}
		}
		doc, rewriteErr := transform.copyDocument(value, maxDocumentBytes)
		if rewriteErr != nil {
			return rewriteErr
		}
		if checkMeta != nil && len(checkMeta.Checks) != 0 {
			if err := checkMeta.validateRowChecks(doc, false, ExprEnv{}); err != nil {
				return err
			}
		}
		size := len(key) + len(doc)
		if size > target.MaxBatchBytes() {
			return durable.ErrBatchTooLarge
		}
		if len(batch) == cap(batch) || batchBytes > target.MaxBatchBytes()-size {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, seedDocument{key: string(key), document: doc})
		batchBytes += size
		return nil
	})
	if err == nil {
		err = flush()
	}
	return err
}

// ColumnReferencedByGeneratedSQL reports the first generated column name in
// columns whose expression references colPath (e.g. "/price"), or "" if none.
func ColumnReferencedByGeneratedSQL(columns []sqlast.ColumnDef, colPath string) string {
	targetCol := strings.TrimPrefix(colPath, "/")
	if targetCol == "" {
		return ""
	}
	for i := range columns {
		c := columns[i]
		if !c.HasGenerated || strings.TrimSpace(c.GeneratedSQL) == "" || c.Path == nil {
			continue
		}
		cPtr := string(c.Path.AppendPointer(nil))
		if cPtr == colPath {
			continue
		}
		var p sqlast.Parser
		var stmt sqlast.Statement
		if err := p.ParseStatement(&stmt, "SELECT ("+c.GeneratedSQL+") FROM _gen"); err != nil {
			continue
		}
		if stmt.Select != nil && len(stmt.Select.Columns) > 0 {
			col := stmt.Select.Columns[0]
			if scalarReferencesColumn(col.Scalar, targetCol) || pathReferencesColumn(col.Path, targetCol) {
				return strings.TrimPrefix(cPtr, "/")
			}
		}
	}
	return ""
}

// RewriteCheckColumnName rewrites standalone column references matching oldCol
// to newCol in a CHECK constraint SQL expression, leaving string literals,
// comments, function names, and dotted field paths untouched.
func RewriteCheckColumnName(checkSQL, oldCol, newCol string) string {
	if checkSQL == "" || oldCol == "" || newCol == "" || oldCol == newCol {
		return checkSQL
	}
	var out strings.Builder
	out.Grow(len(checkSQL))
	n := len(checkSQL)
	var prevNonSpace byte
	for i := 0; i < n; {
		c := checkSQL[i]
		// Single-quoted string literal
		if c == '\'' {
			start := i
			i++
			for i < n {
				if checkSQL[i] == '\'' {
					i++
					if i < n && checkSQL[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			out.WriteString(checkSQL[start:i])
			prevNonSpace = '\''
			continue
		}
		// Line comment
		if c == '-' && i+1 < n && checkSQL[i+1] == '-' {
			start := i
			i += 2
			for i < n && checkSQL[i] != '\n' {
				i++
			}
			out.WriteString(checkSQL[start:i])
			continue
		}
		// Block comment
		if c == '/' && i+1 < n && checkSQL[i+1] == '*' {
			start := i
			i += 2
			for i+1 < n && !(checkSQL[i] == '*' && checkSQL[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			out.WriteString(checkSQL[start:i])
			continue
		}
		// Double-quoted identifier
		if c == '"' {
			start := i
			i++
			var unquoted strings.Builder
			for i < n {
				if checkSQL[i] == '"' {
					i++
					if i < n && checkSQL[i] == '"' {
						unquoted.WriteByte('"')
						i++
						continue
					}
					break
				}
				unquoted.WriteByte(checkSQL[i])
				i++
			}
			if prevNonSpace != '.' && unquoted.String() == oldCol {
				out.WriteByte('"')
				out.WriteString(strings.ReplaceAll(newCol, "\"", "\"\""))
				out.WriteByte('"')
			} else {
				out.WriteString(checkSQL[start:i])
			}
			prevNonSpace = '"'
			continue
		}
		// Unquoted identifier
		if isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(checkSQL[i]) {
				i++
			}
			ident := checkSQL[start:i]
			nextIdx := i
			for nextIdx < n && (checkSQL[nextIdx] == ' ' || checkSQL[nextIdx] == '\t' || checkSQL[nextIdx] == '\n' || checkSQL[nextIdx] == '\r') {
				nextIdx++
			}
			isFuncCall := nextIdx < n && checkSQL[nextIdx] == '('
			if prevNonSpace != '.' && !isFuncCall && strings.EqualFold(ident, oldCol) {
				if isPlainSQLIdent(newCol) {
					out.WriteString(newCol)
				} else {
					out.WriteByte('"')
					out.WriteString(strings.ReplaceAll(newCol, "\"", "\"\""))
					out.WriteByte('"')
				}
			} else {
				out.WriteString(ident)
			}
			prevNonSpace = 'a'
			continue
		}
		out.WriteByte(c)
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			prevNonSpace = c
		}
		i++
	}
	return out.String()
}

func isPlainSQLIdent(s string) bool {
	if len(s) == 0 || !isSQLIdentStart(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isSQLIdentPart(s[i]) {
			return false
		}
	}
	return true
}
