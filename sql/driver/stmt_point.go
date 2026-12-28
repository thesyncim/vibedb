package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// queryRows is the typed query primitive shared by database/sql and the public
// runtime. args must be connection-owned storage: it is cleared on return so an
// idle session never pins caller values. Runtime callers copy interface headers
// into conn.args before arriving here.
func (s *stmt) tryFastDirectPointQuery(ctx context.Context, args []any) (*rows, bool, error) {
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		return nil, true, err
	}
	if err := s.conn.usable(ctx); err != nil {
		return nil, true, err
	}
	if s.conn.open {
		return nil, true, errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	c := s.conn
	c.db.mu.RLock()
	t, ok := c.db.tables.find(s.query.Table())
	if !ok || t == nil || t.meta.Partitioning != nil || t.meta.isUnpopulatedMatView() || t.collection == nil || s.pointPath != t.rowKeyPath() {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	limits, limitErr := t.mutationLimits()
	if limitErr != nil {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	keys, keyErr := c.bindPointPredicateKeys(s.pointPredicate, args, limits.MaxKeyBytes)
	if keyErr != nil || len(keys) != 1 {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	memLimit, memErr := driverQueryMemory(c.exec.Options)
	if memErr != nil {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	if !t.isColumnar() {
		if whereKey, _, projKeys, specOK := s.query.DirectPointSpec(); specOK && len(projKeys) <= len(s.pointProjVals) {
			if s.pointProjSc == nil {
				s.pointProjSc = new(durable.PointFieldScratch)
			}
			whereVal, pFound, pSupported, pErr := t.collection.ProjectPointFields(
				byteview.Bytes(keys[0]), whereKey, projKeys, s.pointProjVals[:len(projKeys)], s.pointProjSc,
			)
			c.db.mu.RUnlock()
			if pErr == nil && pSupported && pFound {
				cur, filled, fillErr := s.query.FillDirectPointValues(&c.exec, whereVal, s.pointProjVals[:len(projKeys)], args)
				if filled {
					if fillErr != nil {
						return nil, true, fillErr
					}
					if err := contextCheckpoint(ctx); err != nil {
						return nil, true, err
					}
					c.open = true
					return c.resetRows(s, cur, nil), true, nil
				}
			}
			// Re-acquire RLock for fallback path only when direct projection declined.
			c.db.mu.RLock()
			t, ok = c.db.tables.find(s.query.Table())
			if !ok || t == nil || t.meta.isUnpopulatedMatView() || t.collection == nil || s.pointPath != t.rowKeyPath() {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
		}
	}
	document := c.pointRaw[:0]
	var found bool
	var readErr error
	if t.isColumnar() {
		document, found, readErr = getColumnarRowJSONFromTable(document, t.collection, byteview.Bytes(keys[0]))
	} else {
		document, found, readErr = t.collection.AppendDocument(document, byteview.Bytes(keys[0]))
	}
	c.pointRaw = document
	c.db.mu.RUnlock()
	if readErr != nil || !found {
		return nil, false, nil
	}
	if memLimit >= 0 && int64(len(keys[0]))+int64(len(document)) > memLimit {
		return nil, false, nil
	}
	c.pointSource.Bind(document)
	cur, handled, runErr := s.query.RunDirectPointRaw(&c.exec, document, args, query.FromValidatedRaw(&c.pointSource))
	if !handled {
		return nil, false, nil
	}
	if runErr != nil {
		return nil, true, runErr
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	c.open = true
	return c.resetRows(s, cur, nil), true, nil
}

// pointTableSource copies only the primary-key candidates into a
// connection-owned scratch Segment. Segment.Reset retains its arenas, so after
// one warm execution this preserves the O(candidate keys) point-read path
// without constructing a heap Table for every query.
//
// Result cells from a Segment borrow it. The connection's one-open-rows rule
// therefore is also the lifetime fence: another query cannot Reset pointDocs
// until the current rows have closed.
func (c *conn) pointTableSource(
	ctx context.Context,
	t *table,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	if !t.isColumnar() {
		return c.pointDiskTableSource(ctx, t.collection, keys, validatedRaw)
	}
	c.pointDocs.Reset()
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	document := c.pointRaw[:0]
	if validatedRaw && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		var found bool
		document, found, err = getColumnarRowJSONFromTable(document, t.collection, byteview.Bytes(keys[0]))
		c.pointRaw = document
		if err != nil {
			return query.Source{}, err
		}
		if !found {
			return query.FromSnapshot(store.Snapshot{}), nil
		}
		if err := budget.add(keys[0], document); err != nil {
			return query.Source{}, err
		}
		c.pointSource.Bind(document)
		return query.FromValidatedRaw(&c.pointSource), nil
	}
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var found bool
		document, found, err = getColumnarRowJSONFromTable(document[:0], t.collection, byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			return query.Source{}, err
		}
		if found {
			if err := budget.add(key, document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (c *conn) pointDiskTableSource(
	ctx context.Context,
	collection *durable.Table,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	c.pointDocs.Reset()
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	document := c.pointRaw[:0]
	if validatedRaw && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		var found bool
		document, found, err = collection.AppendDocument(document, byteview.Bytes(keys[0]))
		c.pointRaw = document
		if err != nil {
			return query.Source{}, err
		}
		if !found {
			return query.FromSnapshot(store.Snapshot{}), nil
		}
		if err := budget.add(keys[0], document); err != nil {
			return query.Source{}, err
		}
		c.pointSource.Bind(document)
		return query.FromValidatedRaw(&c.pointSource), nil
	}
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var (
			found bool
			err   error
		)
		document, found, err = collection.AppendDocument(document[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			return query.Source{}, err
		}
		if found {
			if err := budget.add(key, document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			// Reserve only on cold materialization. A flat point document
			// usually needs fewer than 16 entries; wider shapes retain the
			// ordinary spill/growth path after this capacity hint.
			if c.pointDocs.Len() == 0 {
				c.pointDocs.Reserve(1, len(document), 16)
			}
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (c *conn) pointTransactionSource(
	ctx context.Context,
	state *txTable,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	c.pointDocs.Reset()
	c.pointSource.Bind(nil)
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	if validatedRaw && state.pointBacked && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		key := keys[0]
		if !state.Keep(byteview.Bytes(key)) ||
			!state.pointFound || key != state.pointKey {
			return query.FromSnapshot(store.Snapshot{}), nil
		}
		if err := budget.add(key, state.pointDocument); err != nil {
			return query.Source{}, err
		}
		c.pointSource.Bind(state.pointDocument)
		return query.FromValidatedRaw(&c.pointSource), nil
	}
	document := c.pointRaw[:0]
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var (
			found bool
			err   error
		)
		document, found, err = state.appendRaw(document[:0], key)
		if err != nil {
			c.pointRaw = document
			return query.Source{}, err
		}
		if found {
			if err := budget.add(key, document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			// Reserve only on cold materialization. A flat point document
			// usually needs fewer than 16 entries; wider shapes retain the
			// ordinary spill/growth path after this capacity hint.
			if c.pointDocs.Len() == 0 {
				c.pointDocs.Reserve(1, len(document), 16)
			}
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

var errPointMaterializationTooLarge = errors.New(
	"vibedb: primary point-source materialization exceeds the query memory bound")

type pointMaterializationBudget struct {
	limit int64
	used  int64
}

func (b *pointMaterializationBudget) add(key string, document []byte) error {
	return b.addBytes(len(key), document)
}

func (b *pointMaterializationBudget) addBytes(keyBytes int, document []byte) error {
	raw := int64(keyBytes) + int64(len(document))
	remaining := b.limit - b.used
	if remaining < joinMaterializationRowBytes ||
		raw > (remaining-joinMaterializationRowBytes)/
			joinMaterializationExpansion {
		return errPointMaterializationTooLarge
	}
	b.used += raw*joinMaterializationExpansion + joinMaterializationRowBytes
	return nil
}
