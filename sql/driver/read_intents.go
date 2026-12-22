package driver

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// checkReadIntents refuses a statement whose rows a pending transaction may
// change. Such a transaction can already be committed, so its rows must be
// neither skipped nor read half. A statement over one table depends only on
// its primary-key range; other statements depend on every table they name.
func (s *stmt) checkReadIntents(args []any, candidateKeys [][]byte) error {
	if s.conn.tx == nil || s.conn.tx.intentCut == nil {
		return nil
	}
	cut := s.conn.tx.intentCut
	if s.query == nil || s.virtualCatalog || s.hasTempDep || s.referencesGraph || s.views != nil {
		return cut.CheckAllIntents()
	}
	if !s.requiresCatalogSource() {
		if s.query.Table() == "" {
			return nil
		}
		state := s.conn.tx.tables[s.query.Table()]
		if state == nil || state.readCut != cut {
			return cut.CheckAllIntents()
		}
		spans, err := s.readIntentSpans(state, args, candidateKeys)
		if err != nil {
			return err
		}
		return cut.CheckIntents(spans)
	}
	spans := make([]replicatedstate.IntentSpan, 0, len(s.dependencies)+1)
	add := func(name string) bool {
		state := s.conn.tx.tables[name]
		if state == nil || state.readCut != cut {
			return false
		}
		if !slices.ContainsFunc(spans, func(span replicatedstate.IntentSpan) bool {
			return span.Relation == state.readRelation
		}) {
			spans = append(spans, replicatedstate.IntentSpan{Relation: state.readRelation})
		}
		return true
	}
	if name := s.query.Table(); name != "" && !add(name) {
		return cut.CheckAllIntents()
	}
	for i := range s.dependencies {
		if !add(s.dependencies[i].name) {
			return cut.CheckAllIntents()
		}
	}
	if len(spans) == 0 {
		return cut.CheckAllIntents()
	}
	return cut.CheckIntents(spans)
}

// readIntentSpans returns the primary keys that a statement over one table
// can read: those its predicate names, or the whole table.
func (s *stmt) readIntentSpans(
	state *txTable, args []any, candidateKeys [][]byte,
) ([]replicatedstate.IntentSpan, error) {
	whole := []replicatedstate.IntentSpan{{Relation: state.readRelation}}
	if candidateKeys != nil || s.pointCandidate && s.pointPath == state.primaryKey {
		var keys []string
		var err error
		if candidateKeys != nil {
			keys, err = s.conn.borrowPointCandidateKeys(candidateKeys, state.limits.MaxKeyBytes)
		} else {
			keys, err = s.conn.bindPointPredicateKeys(s.pointPredicate, args, state.limits.MaxKeyBytes)
		}
		if err != nil {
			return nil, err
		}
		spans := make([]replicatedstate.IntentSpan, len(keys))
		for i, key := range keys {
			// The next possible key ends the span of one key.
			bound := append([]byte(key), 0)
			spans[i] = replicatedstate.IntentSpan{
				Relation: state.readRelation, Lower: bound[:len(key)], Upper: bound,
			}
		}
		return spans, nil
	}
	if state.incarnation.isColumnar() || !s.transactionPrimaryRangeEligible(state) {
		return whole, nil
	}
	bounds, eligible, empty, err := s.conn.bindPrimaryRangeProgram(s.primaryRange, args, state.limits.MaxKeyBytes)
	switch {
	case err != nil:
		return nil, err
	case empty:
		return nil, nil
	case !eligible:
		return whole, nil
	}
	whole[0].Lower, whole[0].Upper = bounds.lower, bounds.upper
	whole[0].LowerExclusive = bounds.lowerExclusive
	return whole, nil
}
