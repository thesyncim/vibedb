package driver

import (
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

type fastPointPlan struct {
	epoch       *catalogLayoutEpoch
	collection  *durable.Table
	columnar    bool
	isComposite bool
	eligible    bool
	simpleParam bool
	maxKeyBytes int
	whereKey    string
	whereParam  int
	projKeys    []string
	colPlan     columnarPointPlan
	compPlan    compositePKPlan
}

func (s *stmt) bindFastPointPlan(db *database) *fastPointPlan {
	if db.closedAtomic.Load() {
		return nil
	}
	epoch := db.layoutEpoch.Load()
	if epoch == nil {
		return nil
	}
	fp := s.fastPoint
	if fp == nil || fp.epoch != epoch {
		db.mu.RLock()
		prev := fp
		fp = &fastPointPlan{epoch: db.layoutEpoch.Load()}
		if t, ok := db.tables.find(s.query.Table()); ok && t != nil &&
			t.meta != nil && t.meta.Partitioning == nil &&
			!t.meta.isUnpopulatedMatView() && t.collection != nil {
			if s.compositePointCandidate && len(t.meta.PrimaryKeys) > 1 {
				projKeys := s.query.DirectPointProjKeys()
				if len(projKeys) > 0 && len(projKeys) <= 8 && s.computed == nil {
					if comp, compOK := bindCompositePKPlan(s, t, s.query.DrivingPredicate()); compOK &&
						comp.exactCanonical && s.query.DirectPointWhereCount() == comp.arity {
						fp.collection = t.collection
						fp.columnar = t.isColumnar()
						fp.isComposite = true
						fp.maxKeyBytes = comp.maxKeyBytes
						fp.projKeys = projKeys
						fp.compPlan = comp
						if fp.columnar {
							if prev != nil && prev.columnar {
								fp.colPlan = prev.colPlan
							}
							if !fp.colPlan.bind(t.columnarSchema, "", projKeys) {
								fp.colPlan = columnarPointPlan{}
							}
						}
						fp.eligible = true
					}
				}
			} else if s.pointPath == t.rowKeyPath() {
				if limits, limitErr := t.mutationLimits(); limitErr == nil {
					if whereKey, whereParam, projKeys, specOK := s.query.DirectPointSpec(); specOK && len(projKeys) <= 8 {
						fp.collection = t.collection
						fp.columnar = t.isColumnar()
						fp.maxKeyBytes = limits.MaxKeyBytes
						fp.whereKey = whereKey
						fp.whereParam = whereParam
						fp.projKeys = projKeys
						fp.simpleParam = s.pointPredicate != nil &&
							s.pointPredicate.Kind == sqlast.ExprCompare &&
							s.pointPredicate.Value.Kind == sqlast.OperandParam &&
							s.computed == nil &&
							len(s.paramColumnTypes) == 0
						if fp.columnar {
							if prev != nil && prev.columnar {
								fp.colPlan = prev.colPlan
							}
							if !fp.colPlan.bind(t.columnarSchema, whereKey, projKeys) {
								fp.colPlan = columnarPointPlan{}
							}
						}
						fp.eligible = true
					}
				}
			}
		}
		db.mu.RUnlock()
		s.fastPoint = fp
	}
	if !fp.eligible {
		return nil
	}
	return fp
}

func encodeDirectPointScalarKey(dst []byte, arg any, maxKeyBytes int) ([]byte, bool, bool) {
	switch v := arg.(type) {
	case int64:
		out := orderedkey.AppendInt64Ascending(dst, v)
		if len(out) > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case *int64:
		if v == nil {
			return dst, false, false
		}
		out := orderedkey.AppendInt64Ascending(dst, *v)
		if len(out) > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case string:
		b := byteview.Bytes(v)
		if len(b)+2 > maxKeyBytes {
			return dst, false, false
		}
		out, ok := orderedkey.AppendString(dst, b, orderedkey.Ascending)
		if !ok || len(out) > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case *string:
		if v == nil {
			return dst, false, false
		}
		b := byteview.Bytes(*v)
		if len(b)+2 > maxKeyBytes {
			return dst, false, false
		}
		out, ok := orderedkey.AppendString(dst, b, orderedkey.Ascending)
		if !ok || len(out) > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case bool:
		if maxKeyBytes < 1 {
			return dst, false, false
		}
		out, ok := orderedkey.AppendBool(dst, v, orderedkey.Ascending)
		if !ok || len(out) > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case *bool:
		if v == nil {
			return dst, false, false
		}
		if maxKeyBytes < 1 {
			return dst, false, false
		}
		out, ok := orderedkey.AppendBool(dst, *v, orderedkey.Ascending)
		if !ok || len(out) > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case nil:
		return dst, false, true
	default:
		return dst, false, false
	}
}

func (s *stmt) tryFastDirectPointQuery(ctx context.Context, args []any) (*rows, bool, error) {
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, true, err
	}
	c := s.conn
	var (
		fp       *fastPointPlan
		memLimit int64
	)
	if s.compositePointCandidate && s.computed == nil {
		if err := s.checkQueryReady(ctx); err != nil {
			return nil, true, err
		}
		var memErr error
		memLimit, memErr = driverQueryMemory(c.exec.Options)
		if memErr != nil {
			return nil, false, nil
		}
		fp = s.bindFastPointPlan(c.db)
		if fp == nil || !fp.isComposite {
			if len(s.paramColumnTypes) != 0 {
				var err error
				args, err = s.completeArgs(args)
				if err != nil {
					return nil, true, err
				}
			}
			if fp == nil {
				return nil, false, nil
			}
		}
	} else {
		if s.computed != nil || len(s.paramColumnTypes) != 0 {
			var err error
			args, err = s.completeArgs(args)
			if err != nil {
				return nil, true, err
			}
		}
		if err := s.checkQueryReady(ctx); err != nil {
			return nil, true, err
		}
		var memErr error
		memLimit, memErr = driverQueryMemory(c.exec.Options)
		if memErr != nil {
			return nil, false, nil
		}
		fp = s.bindFastPointPlan(c.db)
		if fp == nil {
			return nil, false, nil
		}
	}
	var keyStack [512]byte
	var keyBytes []byte
	if fp.isComposite {
		var isNull, ok bool
		keyBytes, isNull, ok = fp.compPlan.encodeFromArgs(keyStack[:0], args, false)
		if !ok {
			return nil, false, nil
		}
		if isNull {
			if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
				if fillErr != nil {
					return nil, true, fillErr
				}
				c.open = true
				return c.resetRows(s, cur, nil), true, nil
			}
			return nil, false, nil
		}
		if fp.columnar {
			if fp.colPlan.schema != nil {
				status, pErr := fp.colPlan.lookup(fp.collection, keyBytes)
				switch status {
				case durable.PointHit:
					cur, filled, fillErr := s.query.FillDirectPointColumnarDirect(
						&c.exec, &fp.colPlan.batch, fp.colPlan.projPos, args,
					)
					if filled {
						if fillErr != nil {
							return nil, true, fillErr
						}
						c.open = true
						return c.resetRows(s, cur, nil), true, nil
					}
				case durable.PointAbsent:
					if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
						if fillErr != nil {
							return nil, true, fillErr
						}
						c.open = true
						return c.resetRows(s, cur, nil), true, nil
					}
					return nil, false, nil
				case durable.PointError:
					if errors.Is(pErr, durable.ErrClosed) || c.db.layoutEpoch.Load() != fp.epoch {
						s.fastPoint = nil
						return nil, false, nil
					}
					return nil, true, pErr
				}
			}
			return nil, false, nil
		}
		var values [8]durable.PointFieldValue
		if s.pointProjSc == nil {
			s.pointProjSc = new(durable.PointFieldScratch)
		}
		_, status, pErr := fp.collection.ProjectPointFieldsStatus(
			keyBytes, "", fp.projKeys, values[:len(fp.projKeys)], s.pointProjSc,
		)
		switch status {
		case durable.PointHit:
			cur, filled, fillErr := s.query.FillDirectPointValuesDirect(&c.exec, values[:len(fp.projKeys)], args)
			if filled {
				if fillErr != nil {
					return nil, true, fillErr
				}
				c.open = true
				return c.resetRows(s, cur, nil), true, nil
			}
		case durable.PointAbsent:
			if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
				if fillErr != nil {
					return nil, true, fillErr
				}
				c.open = true
				return c.resetRows(s, cur, nil), true, nil
			}
			return nil, false, nil
		case durable.PointError:
			if errors.Is(pErr, durable.ErrClosed) || c.db.layoutEpoch.Load() != fp.epoch {
				s.fastPoint = nil
				return nil, false, nil
			}
			return nil, true, pErr
		}
		return nil, false, nil
	}
	if fp.simpleParam && fp.whereParam >= 0 && fp.whereParam < len(args) {
		var matchable, ok bool
		keyBytes, matchable, ok = encodeDirectPointScalarKey(keyStack[:0], args[fp.whereParam], fp.maxKeyBytes)
		if ok {
			if !matchable {
				if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
					if fillErr != nil {
						return nil, true, fillErr
					}
					c.open = true
					return c.resetRows(s, cur, nil), true, nil
				}
				return nil, false, nil
			}
		} else {
			keys, keyErr := c.bindPointPredicateKeys(s.pointPredicate, args, fp.maxKeyBytes)
			if keyErr != nil || len(keys) != 1 {
				return nil, false, nil
			}
			keyBytes = byteview.Bytes(keys[0])
		}
	} else {
		keys, keyErr := c.bindPointPredicateKeys(s.pointPredicate, args, fp.maxKeyBytes)
		if keyErr != nil || len(keys) != 1 {
			return nil, false, nil
		}
		keyBytes = byteview.Bytes(keys[0])
	}

	if fp.columnar {
		if fp.colPlan.schema != nil {
			status, pErr := fp.colPlan.lookup(fp.collection, keyBytes)
			switch status {
			case durable.PointHit:
				cur, filled, fillErr := s.query.FillDirectPointColumnar(
					&c.exec, &fp.colPlan.batch, fp.colPlan.wherePos, fp.colPlan.projPos, args,
				)
				if filled {
					if fillErr != nil {
						return nil, true, fillErr
					}
					c.open = true
					return c.resetRows(s, cur, nil), true, nil
				}
			case durable.PointAbsent:
				if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
					if fillErr != nil {
						return nil, true, fillErr
					}
					c.open = true
					return c.resetRows(s, cur, nil), true, nil
				}
				return nil, false, nil
			case durable.PointError:
				if errors.Is(pErr, durable.ErrClosed) || c.db.layoutEpoch.Load() != fp.epoch {
					s.fastPoint = nil
					return nil, false, nil
				}
				return nil, true, pErr
			}
		}
	} else {
		var values [8]durable.PointFieldValue
		if s.pointProjSc == nil {
			s.pointProjSc = new(durable.PointFieldScratch)
		}
		whereVal, status, pErr := fp.collection.ProjectPointFieldsStatus(
			keyBytes, fp.whereKey, fp.projKeys, values[:len(fp.projKeys)], s.pointProjSc,
		)
		switch status {
		case durable.PointHit:
			cur, filled, fillErr := s.query.FillDirectPointValues(&c.exec, whereVal, values[:len(fp.projKeys)], args)
			if filled {
				if fillErr != nil {
					return nil, true, fillErr
				}
				c.open = true
				return c.resetRows(s, cur, nil), true, nil
			}
		case durable.PointAbsent:
			if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
				if fillErr != nil {
					return nil, true, fillErr
				}
				c.open = true
				return c.resetRows(s, cur, nil), true, nil
			}
			return nil, false, nil
		case durable.PointError:
			if errors.Is(pErr, durable.ErrClosed) || c.db.layoutEpoch.Load() != fp.epoch {
				s.fastPoint = nil
				return nil, false, nil
			}
			return nil, true, pErr
		}
	}

	document := c.pointRaw[:0]
	var found bool
	var readErr error
	if fp.columnar {
		document, found, readErr = getColumnarRowJSONFromTable(document, fp.collection, keyBytes)
	} else {
		document, found, readErr = fp.collection.AppendDocument(document, keyBytes)
	}
	c.pointRaw = document
	if readErr != nil {
		if errors.Is(readErr, durable.ErrClosed) || c.db.layoutEpoch.Load() != fp.epoch {
			s.fastPoint = nil
			return nil, false, nil
		}
		return nil, true, readErr
	}
	if !found {
		if cur, filled, fillErr := s.query.FillDirectPointEmpty(&c.exec, args); filled {
			if fillErr != nil {
				return nil, true, fillErr
			}
			c.open = true
			return c.resetRows(s, cur, nil), true, nil
		}
		return nil, false, nil
	}
	if memLimit >= 0 && int64(len(keyBytes))+int64(len(document)) > memLimit {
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
	return c.pointSourceInto(ctx, t.collection, nil, keys, validatedRaw, t.isColumnar())
}

func (c *conn) pointTransactionSource(
	ctx context.Context,
	state *txTable,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	return c.pointSourceInto(ctx, nil, state, keys, validatedRaw, false)
}

func (c *conn) pointSourceInto(
	ctx context.Context,
	collection *durable.Table,
	state *txTable,
	keys []string,
	validatedRaw bool,
	columnar bool,
) (query.Source, error) {
	c.pointDocs.Reset()
	if state != nil {
		c.pointSource.Bind(nil)
	}
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	if validatedRaw && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		key := keys[0]
		if state != nil && state.pointBacked {
			if !state.Keep(byteview.Bytes(key)) || !state.pointFound || key != state.pointKey {
				return query.FromSnapshot(store.Snapshot{}), nil
			}
			if err := budget.add(key, state.pointDocument); err != nil {
				return query.Source{}, err
			}
			c.pointSource.Bind(state.pointDocument)
			return query.FromValidatedRaw(&c.pointSource), nil
		}
		if state == nil {
			document := c.pointRaw[:0]
			var found bool
			if columnar {
				document, found, err = getColumnarRowJSONFromTable(document, collection, byteview.Bytes(key))
			} else {
				document, found, err = collection.AppendDocument(document, byteview.Bytes(key))
			}
			c.pointRaw = document
			if err != nil {
				return query.Source{}, err
			}
			if !found {
				return query.FromSnapshot(store.Snapshot{}), nil
			}
			if err := budget.add(key, document); err != nil {
				return query.Source{}, err
			}
			c.pointSource.Bind(document)
			return query.FromValidatedRaw(&c.pointSource), nil
		}
	}
	if state == nil && len(keys) > 1 {
		var order []int
		var stackOrder [64]int
		if len(keys) <= len(stackOrder) {
			order = stackOrder[:len(keys)]
		} else {
			if cap(c.pointKeyOrder) < len(keys) {
				c.pointKeyOrder = make([]int, len(keys))
			}
			order = c.pointKeyOrder[:len(keys)]
		}
		for i := range keys {
			order[i] = i
		}
		sorted := true
		for i := 1; i < len(keys); i++ {
			if keys[i-1] > keys[i] {
				sorted = false
				break
			}
		}
		if !sorted {
			slices.SortFunc(order, func(i, j int) int {
				if keys[i] < keys[j] {
					return -1
				}
				if keys[i] > keys[j] {
					return 1
				}
				return 0
			})
		}
		if err := collection.SnapshotInto(&c.insertSnapshot); err != nil {
			return query.Source{}, err
		}
		defer c.insertSnapshot.Close()
		bs := c.insertSnapshot.BeginBatchProbe(&c.batchProbe)
		defer bs.End()
		var colBatch *columnbatch.Batch
		if columnar {
			colBatch = columnbatch.GetBatch()
			defer columnbatch.PutBatch(colBatch)
		}
		document := c.pointRaw[:0]
		for _, idx := range order {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			key := keys[idx]
			var found bool
			if columnar {
				found, err = bs.ProbeColumnarInto(byteview.Bytes(key), nil, colBatch)
				if err == nil && found && colBatch.Rows > 0 {
					document = appendColumnarBatchRowJSON(document[:0], colBatch, 0)
				} else {
					found = false
				}
			} else {
				document, found, err = bs.ProbeDocument(byteview.Bytes(key), document[:0])
			}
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
				if !columnar && c.pointDocs.Len() == 0 {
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
	document := c.pointRaw[:0]
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var found bool
		switch {
		case state != nil:
			document, found, err = state.appendRaw(document[:0], key)
		case columnar:
			document, found, err = getColumnarRowJSONFromTable(document[:0], collection, byteview.Bytes(key))
		default:
			document, found, err = collection.AppendDocument(document[:0], byteview.Bytes(key))
		}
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
			if !columnar && c.pointDocs.Len() == 0 {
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
