package driver

import (
	"bytes"
	"context"
	"errors"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// captureInsertConflictImagesLocked evaluates an INSERT ... ON CONFLICT and
// visits each row's images without storing anything. Every row is computed
// and checked before the first visit.
func (s *stmt) captureInsertConflictImagesLocked(ctx context.Context, args []any, t *table, limits durable.Options, visit func(key, before, after []byte) error) error {
	c, statement := s.conn, s.mutation
	tree := statement.Tree().Insert
	if !tree.HasConflictAction() {
		return errors.New("vibedb: mutation image capture requires INSERT ON CONFLICT")
	}
	if tree.Source != nil {
		return sqlast.NewFeatureNotSupportedError(statement.SQL(), tree.SourcePos,
			"mutation image capture does not support INSERT ... SELECT with ON CONFLICT")
	}
	arbiter, err := resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
	if err != nil {
		return err
	}
	if err := validateConflictAction(statement, tree.Table, t.meta, args); err != nil {
		return err
	}
	inserts := valuesInsert{
		rows:      newInsertRows(t.meta, t.schema, InsertedColumns{Overriding: tree.Overriding, Columns: tree.Columns}, c.exprEnv(&c.seqSession), limits.MaxDocumentBytes, &c.insertTape),
		statement: statement, insert: tree, args: args,
		primary: t.primary, primaries: t.primaries, maxKeyBytes: limits.MaxKeyBytes,
	}
	if inserts.rows.triggers {
		return errTriggerShape
	}
	candidates, err := inserts.conflictCandidates(ctx, arbiter, limits)
	if err != nil {
		return err
	}
	if err := c.routeInsertSeeds(tree.Table, candidates); err != nil {
		return err
	}
	conflicts, closeRows, err := c.tableConflicts(statement, args, t, arbiter, limits)
	if err != nil {
		return err
	}
	defer closeRows()
	type image struct{ key, before, after []byte }
	images := make([]image, 0, len(candidates))
	postimages := make([]seedDocument, 0, len(candidates))
	err = conflicts.resolve(ctx, candidates, func(key string, before, after []byte) error {
		row := image{key: []byte(key), before: bytes.Clone(before)}
		if after == nil {
			row.after = row.before
		} else {
			var err error
			if row.after, err = canonicalMutationCapturePostimage(after, limits.MaxDocumentBytes); err != nil {
				return err
			}
			postimages = append(postimages, seedDocument{key: key, document: row.after})
		}
		images = append(images, row)
		return nil
	})
	if err != nil {
		return err
	}
	if arbiter != nil {
		if err := validateTableUniquePostimages(ctx, t, postimages, nil); err != nil {
			return err
		}
	}
	for _, row := range images {
		if err := visit(row.key, row.before, row.after); err != nil {
			return err
		}
	}
	return nil
}
