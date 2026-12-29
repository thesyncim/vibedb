package sqloracle

import (
	stdsql "database/sql"
	"fmt"
	"sort"
	"strings"
)

func (s *dmlSession) queryParity(oracle, query string, ordered bool, detailPrefix string) error {
	_, rP, err := queryRows(s.plainDB, query)
	if err != nil {
		return s.discrepancy(oracle, []string{query}, fmt.Sprintf("plain query error: %v", err))
	}
	_, rI, err := queryRows(s.indexedDB, query)
	if err != nil {
		return s.discrepancy(oracle, []string{query}, fmt.Sprintf("indexed query error: %v", err))
	}
	var ok bool
	var detail string
	if ordered {
		ok, detail = orderedEqual(rP, rI)
	} else {
		ok, detail = multisetEqual(rP, rI)
	}
	if !ok {
		return s.discrepancy(oracle, []string{query}, detailPrefix+detail)
	}
	return nil
}

// verifyTableParity asserts full row-for-row parity between plainDB and indexedDB.
func (s *dmlSession) verifyTableParity() error {
	for _, tbl := range []Table{s.parentsTbl, s.childrenTbl} {
		q := fmt.Sprintf("SELECT %s FROM %s ORDER BY id ASC", projectionList(tbl, false), tbl.Name)
		if err := s.queryParity("DML-TableParity", q, true, fmt.Sprintf("table %s mismatch: ", tbl.Name)); err != nil {
			return err
		}
	}
	return nil
}

func optionalInt64(v any) (int64, bool, error) {
	if v == nil {
		return 0, false, nil
	}
	n, err := parseInt64(v)
	if err != nil {
		return 0, false, err
	}
	return n, true, nil
}

func optionalString(v any) (string, bool, error) {
	if v == nil {
		return "", false, nil
	}
	switch x := v.(type) {
	case string:
		return x, true, nil
	case []byte:
		return string(x), true, nil
	default:
		return "", false, fmt.Errorf("unexpected string type %T (%v)", v, v)
	}
}

// verifyGeneratedColumns asserts that every stored GENERATED ALWAYS AS (...)
// column equals both its SQL-recomputed expression AND its independent Go
// ground-truth computation on every row in both plainDB and indexedDB.
func (s *dmlSession) verifyGeneratedColumns() error {
	parentQuery := "SELECT id, grp, val, label, gen_score, (COALESCE(val, 0) * 2 + COALESCE(grp, 0)), gen_tag, ('p:' || COALESCE(label, '')) FROM parents ORDER BY id ASC"
	childQuery := "SELECT id, qty, price, note, gen_total, (qty * price), gen_note, (LOWER(COALESCE(note, ''))) FROM children ORDER BY id ASC"

	for _, dbEntry := range []struct {
		label string
		db    *stdsql.DB
	}{
		{"plain", s.plainDB},
		{"indexed", s.indexedDB},
	} {
		rawP, _, err := queryRows(dbEntry.db, parentQuery)
		if err != nil {
			return s.discrepancy("DML-GeneratedCol", []string{parentQuery}, fmt.Sprintf("%s parents error: %v", dbEntry.label, err))
		}
		for _, row := range rawP {
			if len(row) != 8 {
				return s.discrepancy("DML-GeneratedCol", []string{parentQuery}, fmt.Sprintf("unexpected column count %d", len(row)))
			}
			grp, _, err := optionalInt64(row[1])
			if err != nil {
				return s.discrepancy("DML-GeneratedCol", []string{parentQuery}, fmt.Sprintf("%s parents id=%v grp parse: %v", dbEntry.label, row[0], err))
			}
			val, _, err := optionalInt64(row[2])
			if err != nil {
				return s.discrepancy("DML-GeneratedCol", []string{parentQuery}, fmt.Sprintf("%s parents id=%v val parse: %v", dbEntry.label, row[0], err))
			}
			label, _, err := optionalString(row[3])
			if err != nil {
				return s.discrepancy("DML-GeneratedCol", []string{parentQuery}, fmt.Sprintf("%s parents id=%v label parse: %v", dbEntry.label, row[0], err))
			}
			expectedScore, _ := encodeDriverCellForDiff(val*2+grp, ColNumeric)
			storedScore, err1 := encodeDriverCellForDiff(row[4], ColNumeric)
			sqlScore, err2 := encodeDriverCellForDiff(row[5], ColNumeric)
			if err1 != nil || err2 != nil || storedScore != sqlScore || storedScore != expectedScore {
				return s.discrepancy("DML-GeneratedCol", []string{parentQuery},
					fmt.Sprintf("%s parents.gen_score row id=%v: stored=%s (err=%v) sql=%s (err=%v) go=%s",
						dbEntry.label, row[0], storedScore, err1, sqlScore, err2, expectedScore))
			}
			expectedTag, _ := encodeDriverCellForDiff("p:"+label, ColString)
			storedTag, err3 := encodeDriverCellForDiff(row[6], ColString)
			sqlTag, err4 := encodeDriverCellForDiff(row[7], ColString)
			if err3 != nil || err4 != nil || storedTag != sqlTag || storedTag != expectedTag {
				return s.discrepancy("DML-GeneratedCol", []string{parentQuery},
					fmt.Sprintf("%s parents.gen_tag row id=%v: stored=%s (err=%v) sql=%s (err=%v) go=%s",
						dbEntry.label, row[0], storedTag, err3, sqlTag, err4, expectedTag))
			}
		}

		rawC, _, err := queryRows(dbEntry.db, childQuery)
		if err != nil {
			return s.discrepancy("DML-GeneratedCol", []string{childQuery}, fmt.Sprintf("%s children error: %v", dbEntry.label, err))
		}
		for _, row := range rawC {
			if len(row) != 8 {
				return s.discrepancy("DML-GeneratedCol", []string{childQuery}, fmt.Sprintf("unexpected column count %d", len(row)))
			}
			qty, qtyOK, err := optionalInt64(row[1])
			if err != nil {
				return s.discrepancy("DML-GeneratedCol", []string{childQuery}, fmt.Sprintf("%s children id=%v qty parse: %v", dbEntry.label, row[0], err))
			}
			price, priceOK, err := optionalInt64(row[2])
			if err != nil {
				return s.discrepancy("DML-GeneratedCol", []string{childQuery}, fmt.Sprintf("%s children id=%v price parse: %v", dbEntry.label, row[0], err))
			}
			note, _, err := optionalString(row[3])
			if err != nil {
				return s.discrepancy("DML-GeneratedCol", []string{childQuery}, fmt.Sprintf("%s children id=%v note parse: %v", dbEntry.label, row[0], err))
			}
			var expectedTotal string
			if qtyOK && priceOK {
				expectedTotal, _ = encodeDriverCellForDiff(qty*price, ColNumeric)
			} else {
				expectedTotal = "N"
			}
			storedTotal, err1 := encodeDriverCellForDiff(row[4], ColNumeric)
			sqlTotal, err2 := encodeDriverCellForDiff(row[5], ColNumeric)
			if err1 != nil || err2 != nil || storedTotal != sqlTotal || storedTotal != expectedTotal {
				return s.discrepancy("DML-GeneratedCol", []string{childQuery},
					fmt.Sprintf("%s children.gen_total row id=%v: stored=%s (err=%v) sql=%s (err=%v) go=%s",
						dbEntry.label, row[0], storedTotal, err1, sqlTotal, err2, expectedTotal))
			}
			expectedNote, _ := encodeDriverCellForDiff(strings.ToLower(note), ColString)
			storedNote, err3 := encodeDriverCellForDiff(row[6], ColString)
			sqlNote, err4 := encodeDriverCellForDiff(row[7], ColString)
			if err3 != nil || err4 != nil || storedNote != sqlNote || storedNote != expectedNote {
				return s.discrepancy("DML-GeneratedCol", []string{childQuery},
					fmt.Sprintf("%s children.gen_note row id=%v: stored=%s (err=%v) sql=%s (err=%v) go=%s",
						dbEntry.label, row[0], storedNote, err3, sqlNote, err4, expectedNote))
			}
		}
	}
	return nil
}

// verifyReferentialIntegrity asserts zero orphan child rows across the FK.
func (s *dmlSession) verifyReferentialIntegrity() error {
	q := "SELECT c.id, c.parent_id FROM children AS c LEFT JOIN parents AS p ON c.parent_id = p.id WHERE c.parent_id IS NOT NULL AND p.id IS NULL"
	for _, dbEntry := range []struct {
		label string
		db    *stdsql.DB
	}{
		{"plain", s.plainDB},
		{"indexed", s.indexedDB},
	} {
		raw, _, err := queryRows(dbEntry.db, q)
		if err != nil {
			return s.discrepancy("DML-ReferentialIntegrity", []string{q}, fmt.Sprintf("%s FK check error: %v", dbEntry.label, err))
		}
		if len(raw) > 0 {
			return s.discrepancy("DML-ReferentialIntegrity", []string{q},
				fmt.Sprintf("%s found %d orphan child rows (first: id=%v parent_id=%v)", dbEntry.label, len(raw), raw[0][0], raw[0][1]))
		}
	}
	return nil
}

func (s *dmlSession) pickFrom(pool []string, fallback func() string) string {
	if len(pool) > 0 && s.gen.rng.IntN(100) < 80 {
		return pool[s.gen.rng.IntN(len(pool))]
	}
	return fallback()
}

// buildPostMutationPredicates builds index-targeted predicates specifically
// hitting generated-column indexes, FK indexes, and composite indexes using
// both live and historical (deleted/updated) values.
func (s *dmlSession) buildPostMutationPredicates(tbl Table) []Predicate {
	var preds []Predicate
	addEq := func(sql string) {
		preds = append(preds, Predicate{
			SQL:      sql,
			NullSQL:  fmt.Sprintf("CASE WHEN (%s) THEN 1 WHEN NOT (%s) THEN 0 ELSE NULL END IS NULL", sql, sql),
			CaseSafe: true,
		})
	}

	if tbl.Name == "parents" {
		gs := s.pickFrom(s.histGenScores, func() string { return s.randSmallInt(false) })
		gt := s.pickFrom(s.histGenTags, func() string { return quoteSQLString("p:alpha") })
		grp := s.pickFrom(s.histGrps, func() string { return s.randSmallInt(false) })
		act := s.randBool(false)

		addEq(fmt.Sprintf("gen_score = %s", gs))
		addEq(fmt.Sprintf("gen_tag = %s", gt))
		addEq(fmt.Sprintf("grp = %s AND active = %s", grp, act))
		preds = append(preds, s.gen.GenerateCaseSafePredicate([]Table{tbl}, false, 2))
	} else {
		pid := s.pickFrom(s.histParentIDs, func() string { return "1" })
		gtot := s.pickFrom(s.histGenTotals, func() string { return s.randSmallInt(false) })
		gnote := s.pickFrom(s.histGenNotes, func() string { return quoteSQLString("alpha") })
		flg := s.randBool(false)

		addEq(fmt.Sprintf("parent_id = %s", pid))
		addEq(fmt.Sprintf("gen_total = %s", gtot))
		addEq(fmt.Sprintf("gen_note = %s", gnote))
		addEq(fmt.Sprintf("parent_id = %s AND flag = %s", pid, flg))
		preds = append(preds, s.gen.GenerateCaseSafePredicate([]Table{tbl}, false, 2))
	}
	return preds
}

// verifyPostMutationOracles runs DQP (plainDB vs indexedDB), TLP, and NoREC
// over the post-mutation tables to catch any stale or missing secondary index entries.
func (s *dmlSession) verifyPostMutationOracles() error {
	schema := Schema{
		Seed:    s.seed,
		Tables:  []Table{s.parentsTbl, s.childrenTbl},
		DDL:     s.indexedDDL,
		Inserts: s.history,
	}

	for _, tbl := range []Table{s.parentsTbl, s.childrenTbl} {
		proj := projectionList(tbl, false)
		preds := s.buildPostMutationPredicates(tbl)

		for i, pred := range preds {
			// 1. DQP: plainDB vs indexedDB with WHERE (P) on every generated/FK/composite index.
			q := fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, tbl.Name, pred.SQL)
			if err := s.queryParity("DML-DQP", q, false, ""); err != nil {
				return err
			}

			// 2. TLP and NoREC on indexedDB covering generated-column index + general/composite predicates.
			if i == 0 || i == len(preds)-1 {
				if err := CheckTLP(s.indexedDB, schema, tbl, pred); err != nil {
					return err
				}
				if pred.CaseSafe {
					if err := CheckNoREC(s.indexedDB, schema, tbl, pred); err != nil {
						return err
					}
				}
			}
		}

		// 4. DQP GROUP BY on generated / FK column.
		var groupCol, aggCol Column
		if tbl.Name == "parents" {
			groupCol = tbl.Columns[5] // gen_score
			aggCol = tbl.Columns[2]   // val
		} else {
			groupCol = tbl.Columns[1] // parent_id
			aggCol = tbl.Columns[6]   // gen_total
		}
		qGB := fmt.Sprintf("SELECT %s, COUNT(*), SUM(%s), MIN(%s), MAX(%s) FROM %s GROUP BY %s",
			groupCol.Name, aggCol.Name, aggCol.Name, aggCol.Name, tbl.Name, groupCol.Name)
		rawP, _, err := queryRows(s.plainDB, qGB)
		if err != nil {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, fmt.Sprintf("plain group error: %v", err))
		}
		rawI, _, err := queryRows(s.indexedDB, qGB)
		if err != nil {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, fmt.Sprintf("indexed group error: %v", err))
		}
		var mapP groupAggTable
		if err := mergeGroupRows(&mapP, rawP, groupCol.Type); err != nil {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, fmt.Sprintf("plain group parse: %v", err))
		}
		var mapI groupAggTable
		if err := mergeGroupRows(&mapI, rawI, groupCol.Type); err != nil {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, fmt.Sprintf("indexed group parse: %v", err))
		}
		if ok, detail := groupMapsEqual(&mapP, &mapI); !ok {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, detail)
		}

		// TLP GroupBy on indexedDB.
		if err := CheckTLPGroupBy(s.indexedDB, schema, tbl, groupCol, aggCol, preds[0]); err != nil {
			return err
		}
	}

	// 5. DQP + TLP over parent-child INNER JOIN and LEFT JOIN.
	for _, joinType := range []string{"INNER JOIN", "LEFT JOIN"} {
		joinPred := s.gen.GenerateCaseSafePredicate([]Table{s.parentsTbl, s.childrenTbl}, true, 1)
		proj := projectionList(s.parentsTbl, true) + ", " + projectionList(s.childrenTbl, true)
		qJoin := fmt.Sprintf("SELECT %s FROM parents %s children ON parents.id = children.parent_id WHERE (%s)",
			proj, joinType, joinPred.SQL)
		if err := s.queryParity("DML-DQP-"+joinType, qJoin, false, ""); err != nil {
			return err
		}

		if err := CheckTLPJoin(s.indexedDB, schema, s.parentsTbl, s.childrenTbl, joinType, s.parentsTbl.Columns[0], s.childrenTbl.Columns[1], joinPred); err != nil {
			return err
		}
	}

	return nil
}

// RunDMLMaintenanceSeed creates identical unindexed (plainDB) and indexed
// (indexedDB) parent/child schemas with SERIAL/IDENTITY PKs, GENERATED ALWAYS
// AS (...) STORED columns (with secondary indexes on the generated columns),
// and FOREIGN KEY ... ON DELETE CASCADE/SET NULL/RESTRICT, runs ops randomized
// DML mutations (INSERT, UPDATE, DELETE, ON CONFLICT DO UPDATE, MERGE INTO,
// BEGIN...COMMIT, BEGIN...ROLLBACK) identically against both, and asserts full
// table parity, generated-column invariants, referential integrity, and
// post-mutation DQP + TLP + NoREC.
func RunDMLMaintenanceSeed(plainDB, indexedDB *stdsql.DB, seed uint64, ops int) error {
	if ops <= 0 {
		ops = 16
	}
	gen := NewGenerator(seed)

	fkActions := []string{"CASCADE", "SET NULL", "RESTRICT"}
	fkAction := fkActions[seed%uint64(len(fkActions))]

	parentPK := "SERIAL PRIMARY KEY"
	if gen.rng.IntN(2) == 1 {
		parentPK = "INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY"
	}
	childPK := "SERIAL PRIMARY KEY"
	if gen.rng.IntN(2) == 1 {
		childPK = "INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY"
	}

	createParents := fmt.Sprintf(
		"CREATE TABLE parents ("+
			"id %s, "+
			"grp INTEGER, "+
			"val INTEGER, "+
			"label STRING, "+
			"active BOOLEAN, "+
			"gen_score INTEGER GENERATED ALWAYS AS (COALESCE(val, 0) * 2 + COALESCE(grp, 0)) STORED, "+
			"gen_tag STRING GENERATED ALWAYS AS ('p:' || COALESCE(label, '')) STORED"+
			")", parentPK)

	createChildren := fmt.Sprintf(
		"CREATE TABLE children ("+
			"id %s, "+
			"parent_id INTEGER REFERENCES parents (id) ON DELETE %s, "+
			"qty INTEGER, "+
			"price INTEGER, "+
			"note STRING, "+
			"flag BOOLEAN, "+
			"gen_total INTEGER GENERATED ALWAYS AS (qty * price) STORED, "+
			"gen_note STRING GENERATED ALWAYS AS (LOWER(COALESCE(note, ''))) STORED"+
			")", childPK, fkAction)

	createStaging := "CREATE TABLE staging (" +
		"src_id INTEGER PRIMARY KEY, " +
		"ref_id INTEGER, " +
		"a INTEGER, " +
		"b INTEGER, " +
		"txt STRING, " +
		"flg BOOLEAN, " +
		"op STRING" +
		")"

	plainDDL := []string{createParents, createChildren, createStaging}
	indexedDDL := append([]string(nil), plainDDL...)
	indexedDDL = append(indexedDDL,
		"CREATE INDEX idx_parents_gen_score ON parents (gen_score)",
		"CREATE INDEX idx_parents_gen_tag ON parents (gen_tag)",
		"CREATE INDEX idx_parents_grp_active ON parents (grp, active)",
		"CREATE INDEX idx_children_parent_id ON children (parent_id)",
		"CREATE INDEX idx_children_gen_total ON children (gen_total)",
		"CREATE INDEX idx_children_gen_note ON children (gen_note)",
		"CREATE INDEX idx_children_parent_flag ON children (parent_id, flag)",
	)

	for _, stmt := range plainDDL {
		if _, err := plainDB.Exec(stmt); err != nil {
			return fmt.Errorf("seed=0x%016x plain DDL failed: %s: %w", seed, stmt, err)
		}
	}
	for _, stmt := range indexedDDL {
		if _, err := indexedDB.Exec(stmt); err != nil {
			return fmt.Errorf("seed=0x%016x indexed DDL failed: %s: %w", seed, stmt, err)
		}
	}

	parentsTbl := Table{
		Name: "parents",
		Columns: []Column{
			{Name: "id", Type: ColInteger, PrimaryKey: true, NotNull: true},
			{Name: "grp", Type: ColInteger},
			{Name: "val", Type: ColInteger},
			{Name: "label", Type: ColString},
			{Name: "active", Type: ColBoolean},
			{Name: "gen_score", Type: ColInteger},
			{Name: "gen_tag", Type: ColString},
		},
		Indexes: []Index{
			{Name: "idx_parents_gen_score", Table: "parents", Columns: []string{"gen_score"}},
			{Name: "idx_parents_gen_tag", Table: "parents", Columns: []string{"gen_tag"}},
			{Name: "idx_parents_grp_active", Table: "parents", Columns: []string{"grp", "active"}},
		},
	}
	childrenTbl := Table{
		Name: "children",
		Columns: []Column{
			{Name: "id", Type: ColInteger, PrimaryKey: true, NotNull: true},
			{Name: "parent_id", Type: ColInteger},
			{Name: "qty", Type: ColInteger},
			{Name: "price", Type: ColInteger},
			{Name: "note", Type: ColString},
			{Name: "flag", Type: ColBoolean},
			{Name: "gen_total", Type: ColInteger},
			{Name: "gen_note", Type: ColString},
		},
		Indexes: []Index{
			{Name: "idx_children_parent_id", Table: "children", Columns: []string{"parent_id"}},
			{Name: "idx_children_gen_total", Table: "children", Columns: []string{"gen_total"}},
			{Name: "idx_children_gen_note", Table: "children", Columns: []string{"gen_note"}},
			{Name: "idx_children_parent_flag", Table: "children", Columns: []string{"parent_id", "flag"}},
		},
	}

	sess := &dmlSession{
		seed:           seed,
		gen:            gen,
		fkAction:       fkAction,
		plainDB:        plainDB,
		indexedDB:      indexedDB,
		indexedDDL:     indexedDDL,
		parentsTbl:     parentsTbl,
		childrenTbl:    childrenTbl,
		nextExplicitID: 100,
	}

	// Seed initial parent & child rows inside a single transaction on both DBs.
	sess.history = append(sess.history, "BEGIN")
	txP, err := plainDB.Begin()
	if err != nil {
		return fmt.Errorf("seed=0x%016x begin seed plain tx: %w", seed, err)
	}
	txI, err := indexedDB.Begin()
	if err != nil {
		_ = txP.Rollback()
		return fmt.Errorf("seed=0x%016x begin seed indexed tx: %w", seed, err)
	}
	initParents := 4 + gen.rng.IntN(3)
	for i := 0; i < initParents; i++ {
		if ok, err := sess.execBoth(txP, txI, sess.genParentInsert(false), true); err != nil || !ok {
			_ = txP.Rollback()
			_ = txI.Rollback()
			if err != nil {
				return err
			}
			return fmt.Errorf("seed=0x%016x initial parent insert failed unexpectedly", seed)
		}
	}
	initParentIDs := make([]int64, initParents)
	for i := 0; i < initParents; i++ {
		initParentIDs[i] = int64(i + 1)
	}
	initChildren := 6 + gen.rng.IntN(4)
	for i := 0; i < initChildren; i++ {
		if ok, err := sess.execBoth(txP, txI, sess.genChildInsert(initParentIDs, false, false), true); err != nil || !ok {
			_ = txP.Rollback()
			_ = txI.Rollback()
			if err != nil {
				return err
			}
			return fmt.Errorf("seed=0x%016x initial child insert failed unexpectedly", seed)
		}
	}
	sess.history = append(sess.history, "COMMIT")
	if err := txP.Commit(); err != nil {
		_ = txI.Rollback()
		return fmt.Errorf("seed=0x%016x commit seed plain tx: %w", seed, err)
	}
	if err := txI.Commit(); err != nil {
		return fmt.Errorf("seed=0x%016x commit seed indexed tx: %w", seed, err)
	}

	if err := sess.recordHistoryFromDB(); err != nil {
		return err
	}

	// Build a shuffled mandatory coverage schedule so every seed (even with small
	// ops=10) is guaranteed to exercise UPDATE, DELETE, ON CONFLICT DO UPDATE,
	// MERGE INTO parents, MERGE INTO children, BEGIN...ROLLBACK, and BEGIN...COMMIT.
	// Codes: 0..9 = runOneDML op, -1 = ROLLBACK tx, -2 = COMMIT tx.
	required := []int{
		2,  // UPDATE parents
		3,  // UPDATE children
		4,  // DELETE parents (exercises FK CASCADE/SET NULL/RESTRICT)
		6,  // ON CONFLICT DO UPDATE parents
		7,  // ON CONFLICT DO UPDATE children
		8,  // MERGE INTO parents
		9,  // MERGE INTO children
		-1, // BEGIN ... ROLLBACK
		-2, // BEGIN ... COMMIT
	}
	for i := len(required) - 1; i > 0; i-- {
		j := gen.rng.IntN(i + 1)
		required[i], required[j] = required[j], required[i]
	}

	// Run randomized DML sequence including explicit COMMIT and ROLLBACK transactions.
	for step := 0; step < ops; step++ {
		if step < len(required) {
			switch code := required[step]; code {
			case -1:
				if err := sess.runTxBlock(false); err != nil {
					return err
				}
				if err := sess.verifyTableParity(); err != nil {
					return err
				}
			case -2:
				if err := sess.runTxBlock(true); err != nil {
					return err
				}
			default:
				if _, err := sess.runOneDML(plainDB, indexedDB, false, code); err != nil {
					return err
				}
			}
		} else if gen.rng.IntN(6) == 0 {
			if err := sess.runTxBlock(gen.rng.IntN(2) == 0); err != nil {
				return err
			}
		} else {
			if _, err := sess.runOneDML(plainDB, indexedDB, false, -1); err != nil {
				return err
			}
		}
		if step%4 == 0 {
			if err := sess.recordHistoryFromDB(); err != nil {
				return err
			}
		}
	}

	if err := sess.recordHistoryFromDB(); err != nil {
		return err
	}
	sort.Strings(sess.histGenScores)
	sort.Strings(sess.histGenTags)
	sort.Strings(sess.histParentIDs)
	sort.Strings(sess.histGenTotals)
	sort.Strings(sess.histGenNotes)
	sort.Strings(sess.histGrps)

	// Final invariant verification suite.
	if err := sess.verifyTableParity(); err != nil {
		return err
	}
	if err := sess.verifyGeneratedColumns(); err != nil {
		return err
	}
	if err := sess.verifyReferentialIntegrity(); err != nil {
		return err
	}
	if err := sess.verifyPostMutationOracles(); err != nil {
		return err
	}
	return nil
}
