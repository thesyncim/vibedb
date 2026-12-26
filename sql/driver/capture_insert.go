package driver

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// captureInsertConflictImagesLocked evaluates an INSERT ... ON CONFLICT and
// visits each row's images without storing anything. Every row is computed
// and checked before the first visit.
func (s *stmt) captureInsertConflictImagesLocked(ctx context.Context, args []any, t *table, limits durable.Options, visit func(key, before, after []byte) error) error {
	statement := s.mutation
	tree := statement.Tree().Insert
	if !tree.HasConflictAction() {
		return errors.New("vibedb: mutation image capture requires INSERT ON CONFLICT")
	}
	if tree.Source != nil {
		return sqlast.NewFeatureNotSupportedError(statement.SQL(), tree.SourcePos,
			"mutation image capture does not support INSERT ... SELECT with ON CONFLICT")
	}
	images := &mutationImages{visit: visit}
	_, err := s.conn.runUpsertLocked(ctx, statement, args, t, limits, nil, nil, nil, images)
	return err
}

// mutationImages collects what an INSERT ... ON CONFLICT would change,
// instead of changing it. It sees every row the statement conflicts with, so
// it also visits those that DO NOTHING or WHERE leaves alone.
type mutationImages struct {
	*fileChanges
	visit   func(key, before, after []byte) error
	holders tableaccess.RowBatch
	kept    []mutationImage
	at      *bytemap.Table[int] // where kept has each key
}

type mutationImage struct{ key, before, after []byte }

func (m *mutationImages) Holders(ctx context.Context, index string, keys, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	if index == tableaccess.AnyIndex && len(m.probe.indexes) != 0 {
		// Only the primary key names one row to visit.
		return m.fileChanges.Holders(ctx, index, keys, docs, dst, found)
	}
	if index == tableaccess.AnyIndex {
		index = ""
	}
	m.holders.Reset()
	if err := m.fileChanges.Holders(ctx, index, keys, docs, &m.holders, found); err != nil {
		return err
	}
	for i := range m.holders.Len() {
		key, doc := m.holders.Key(i), m.holders.Doc(i)
		if dst != nil {
			dst.Append(key, doc)
		}
		if m.at == nil || !m.at.Has(key) {
			if !m.writes.hasBytes(key) {
				row := bytes.Clone(doc)
				m.add(key, mutationImage{key: bytes.Clone(key), before: row, after: row})
			}
		}
	}
	return nil
}

func (m *mutationImages) add(key []byte, image mutationImage) {
	if m.at == nil {
		m.at = bytemap.NewTable[int](0)
	}
	m.at.Put(key, len(m.kept))
	m.kept = append(m.kept, image)
}

// finish visits the images. A changed row replaces the unchanged image that
// Holders kept of it.
func (m *mutationImages) finish() error {
	if m.moved {
		return ErrUpdatePrimaryKey
	}
	for i := range m.writes.count() {
		key, w := m.writes.at(i)
		after, err := canonicalMutationCapturePostimage(w.document(), m.limits.MaxDocumentBytes)
		if err != nil {
			return err
		}
		keyBytes := byteview.Bytes(key)
		if m.at != nil {
			if at, seen := m.at.Get(keyBytes); seen {
				m.kept[at].after = after
				continue
			}
		}
		m.add(keyBytes, mutationImage{key: []byte(key), after: after})
	}
	for _, row := range m.kept {
		if err := m.visit(row.key, row.before, row.after); err != nil {
			return err
		}
	}
	return nil
}
