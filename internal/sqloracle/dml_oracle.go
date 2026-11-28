package sqloracle

import (
	stdsql "database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// dmlExec is satisfied by both *stdsql.DB and *stdsql.Tx so DML statements and
// state lookups run identically in autocommit mode and inside explicit transactions.
type dmlExec interface {
	Exec(query string, args ...any) (stdsql.Result, error)
	Query(query string, args ...any) (*stdsql.Rows, error)
}

type dmlSession struct {
	seed      uint64
	gen       *Generator
	fkAction  string
	plainDB   *stdsql.DB
	indexedDB *stdsql.DB

	plainDDL   []string
	indexedDDL []string
	history    []string

	parentsTbl  Table
	childrenTbl Table

	nextExplicitID int64

	// Historical values seen for indexed/generated columns so post-mutation
	// queries probe both live and stale/deleted index keys.
	histGenScores []string
	histGenTags   []string
	histParentIDs []string
	histGenTotals []string
	histGenNotes  []string
	histGrps      []string
}

func (s *dmlSession) discrepancy(oracle string, queries []string, detail string) *Discrepancy {
	ddl := make([]string, 0, len(s.indexedDDL))
	ddl = append(ddl, s.indexedDDL...)
	return &Discrepancy{
		Oracle:  oracle,
		Seed:    s.seed,
		DDL:     ddl,
		Inserts: append([]string(nil), s.history...),
		Queries: queries,
		Detail:  detail,
	}
}

func (s *dmlSession) execBoth(plainExec, idxExec dmlExec, stmt string, checkAffected bool) (okBoth bool, err error) {
	resP, errP := plainExec.Exec(stmt)
	resI, errI := idxExec.Exec(stmt)

	if (errP == nil) != (errI == nil) {
		s.history = append(s.history, stmt)
		return false, s.discrepancy(
			"DML-Parity",
			[]string{stmt},
			fmt.Sprintf("error parity mismatch: plainErr=%v indexedErr=%v", errP, errI),
		)
	}
	if errP != nil {
		// Both failed (e.g., expected FK RESTRICT or invalid parent_id).
		// Comment out in history so copy-pasted reproducers don't abort early.
		s.history = append(s.history, "-- expected error: "+stmt)
		return false, nil
	}
	s.history = append(s.history, stmt)
	if checkAffected {
		affP, aErrP := resP.RowsAffected()
		affI, aErrI := resI.RowsAffected()
		if aErrP == nil && aErrI == nil && affP != affI {
			return false, s.discrepancy(
				"DML-RowsAffected",
				[]string{stmt},
				fmt.Sprintf("RowsAffected mismatch: plain=%d indexed=%d", affP, affI),
			)
		}
	}
	return true, nil
}

func (s *dmlSession) queryInt64IDs(exec dmlExec, table string) ([]int64, error) {
	rows, err := exec.Query(fmt.Sprintf("SELECT id FROM %s ORDER BY id ASC", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var v any
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		id, err := parseInt64(v)
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

func appendUniqueLiteral(dst *[]string, lit string, limit int) {
	if len(*dst) >= limit {
		return
	}
	for _, existing := range *dst {
		if existing == lit {
			return
		}
	}
	*dst = append(*dst, lit)
}

func (s *dmlSession) recordHistoryFromDB() error {
	capture := func(dst *[]string, query string) error {
		raw, _, err := queryRows(s.plainDB, query)
		if err != nil {
			return err
		}
		for _, row := range raw {
			if len(row) == 0 || row[0] == nil {
				continue
			}
			lit := valueToSQLLiteral(row[0])
			if lit == "" || lit == "NULL" {
				continue
			}
			appendUniqueLiteral(dst, lit, 64)
		}
		return nil
	}
	if err := capture(&s.histGenScores, "SELECT gen_score FROM parents"); err != nil {
		return err
	}
	if err := capture(&s.histGenTags, "SELECT gen_tag FROM parents"); err != nil {
		return err
	}
	if err := capture(&s.histGrps, "SELECT grp FROM parents"); err != nil {
		return err
	}
	if err := capture(&s.histParentIDs, "SELECT parent_id FROM children"); err != nil {
		return err
	}
	if err := capture(&s.histGenTotals, "SELECT gen_total FROM children"); err != nil {
		return err
	}
	if err := capture(&s.histGenNotes, "SELECT gen_note FROM children"); err != nil {
		return err
	}
	return nil
}

func valueToSQLLiteral(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "TRUE"
		}
		return "FALSE"
	case int64:
		return strconv.FormatInt(x, 10)
	case []byte:
		return quoteSQLString(string(x))
	case string:
		return quoteSQLString(x)
	default:
		return ""
	}
}

func (s *dmlSession) randSmallInt(allowNull bool) string {
	if allowNull && s.gen.rng.IntN(5) == 0 {
		return "NULL"
	}
	return strconv.Itoa(s.gen.rng.IntN(21) - 10)
}

func (s *dmlSession) randShortString(allowNull bool) string {
	if allowNull && s.gen.rng.IntN(5) == 0 {
		return "NULL"
	}
	words := []string{"", "alpha", "Beta", "GAMMA", "foo_bar", "it's", "café", "x", "Y"}
	return quoteSQLString(words[s.gen.rng.IntN(len(words))])
}

func (s *dmlSession) randBool(allowNull bool) string {
	if allowNull && s.gen.rng.IntN(5) == 0 {
		return "NULL"
	}
	if s.gen.rng.IntN(2) == 0 {
		return "TRUE"
	}
	return "FALSE"
}

func (s *dmlSession) pickParentIDLiteral(parentIDs []int64, allowNull, allowInvalid bool) string {
	if allowInvalid && s.gen.rng.IntN(12) == 0 {
		return "999999"
	}
	if len(parentIDs) == 0 || (allowNull && s.gen.rng.IntN(5) == 0) {
		return "NULL"
	}
	return strconv.FormatInt(parentIDs[s.gen.rng.IntN(len(parentIDs))], 10)
}

func (s *dmlSession) genParentInsert(explicitID bool) string {
	grp := s.randSmallInt(true)
	val := s.randSmallInt(true)
	label := s.randShortString(true)
	active := s.randBool(true)
	if explicitID {
		id := s.nextExplicitID
		s.nextExplicitID++
		return fmt.Sprintf("INSERT INTO parents (id, grp, val, label, active) VALUES (%d, %s, %s, %s, %s)",
			id, grp, val, label, active)
	}
	return fmt.Sprintf("INSERT INTO parents (grp, val, label, active) VALUES (%s, %s, %s, %s)",
		grp, val, label, active)
}

func (s *dmlSession) genChildInsert(parentIDs []int64, explicitID, allowInvalidFK bool) string {
	pid := s.pickParentIDLiteral(parentIDs, true, allowInvalidFK)
	qty := s.randSmallInt(true)
	price := s.randSmallInt(true)
	note := s.randShortString(true)
	flag := s.randBool(true)
	if explicitID {
		id := s.nextExplicitID
		s.nextExplicitID++
		return fmt.Sprintf("INSERT INTO children (id, parent_id, qty, price, note, flag) VALUES (%d, %s, %s, %s, %s, %s)",
			id, pid, qty, price, note, flag)
	}
	return fmt.Sprintf("INSERT INTO children (parent_id, qty, price, note, flag) VALUES (%s, %s, %s, %s, %s)",
		pid, qty, price, note, flag)
}

func (s *dmlSession) genParentUpdate(parentIDs []int64) string {
	if len(parentIDs) == 0 {
		return s.genParentInsert(false)
	}
	id := parentIDs[s.gen.rng.IntN(len(parentIDs))]
	grp := s.randSmallInt(true)
	val := s.randSmallInt(true)
	label := s.randShortString(true)
	active := s.randBool(true)
	switch s.gen.rng.IntN(3) {
	case 0:
		return fmt.Sprintf("UPDATE parents SET grp = %s, val = %s, label = %s, active = %s WHERE id = %d",
			grp, val, label, active, id)
	case 1:
		return fmt.Sprintf("UPDATE parents SET val = %s, label = %s WHERE id = %d", val, label, id)
	default:
		// Multi-row update by grp/active predicate.
		return fmt.Sprintf("UPDATE parents SET val = COALESCE(val, 0) + 1, active = %s WHERE id >= %d AND id <= %d",
			active, id, id+2)
	}
}

func (s *dmlSession) genChildUpdate(parentIDs, childIDs []int64) string {
	if len(childIDs) == 0 {
		return s.genChildInsert(parentIDs, false, false)
	}
	cid := childIDs[s.gen.rng.IntN(len(childIDs))]
	pid := s.pickParentIDLiteral(parentIDs, true, false)
	qty := s.randSmallInt(true)
	price := s.randSmallInt(true)
	note := s.randShortString(true)
	flag := s.randBool(true)
	switch s.gen.rng.IntN(3) {
	case 0:
		return fmt.Sprintf("UPDATE children SET parent_id = %s, qty = %s, price = %s, note = %s, flag = %s WHERE id = %d",
			pid, qty, price, note, flag, cid)
	case 1:
		return fmt.Sprintf("UPDATE children SET qty = %s, price = %s WHERE id = %d", qty, price, cid)
	default:
		return fmt.Sprintf("UPDATE children SET note = %s, flag = %s WHERE id >= %d AND id <= %d",
			note, flag, cid, cid+2)
	}
}

func (s *dmlSession) genParentDelete(parentIDs []int64) string {
	if len(parentIDs) == 0 {
		return "DELETE FROM parents WHERE id = -1"
	}
	id := parentIDs[s.gen.rng.IntN(len(parentIDs))]
	return fmt.Sprintf("DELETE FROM parents WHERE id = %d", id)
}

func (s *dmlSession) genChildDelete(childIDs []int64) string {
	if len(childIDs) == 0 {
		return "DELETE FROM children WHERE id = -1"
	}
	id := childIDs[s.gen.rng.IntN(len(childIDs))]
	return fmt.Sprintf("DELETE FROM children WHERE id = %d", id)
}

func (s *dmlSession) genParentUpsert(parentIDs []int64) string {
	var id int64
	if len(parentIDs) > 0 && s.gen.rng.IntN(4) < 3 {
		id = parentIDs[s.gen.rng.IntN(len(parentIDs))]
	} else {
		id = s.nextExplicitID
		s.nextExplicitID++
	}
	grp := s.randSmallInt(true)
	val := s.randSmallInt(true)
	label := s.randShortString(true)
	active := s.randBool(true)
	return fmt.Sprintf(
		"INSERT INTO parents (id, grp, val, label, active) VALUES (%d, %s, %s, %s, %s) "+
			"ON CONFLICT (id) DO UPDATE SET grp = EXCLUDED.grp, val = EXCLUDED.val, label = EXCLUDED.label, active = EXCLUDED.active",
		id, grp, val, label, active,
	)
}

func (s *dmlSession) genChildUpsert(parentIDs, childIDs []int64) string {
	var id int64
	if len(childIDs) > 0 && s.gen.rng.IntN(4) < 3 {
		id = childIDs[s.gen.rng.IntN(len(childIDs))]
	} else {
		id = s.nextExplicitID
		s.nextExplicitID++
	}
	pid := s.pickParentIDLiteral(parentIDs, true, false)
	qty := s.randSmallInt(true)
	price := s.randSmallInt(true)
	note := s.randShortString(true)
	flag := s.randBool(true)
	return fmt.Sprintf(
		"INSERT INTO children (id, parent_id, qty, price, note, flag) VALUES (%d, %s, %s, %s, %s, %s) "+
			"ON CONFLICT (id) DO UPDATE SET parent_id = EXCLUDED.parent_id, qty = EXCLUDED.qty, price = EXCLUDED.price, note = EXCLUDED.note, flag = EXCLUDED.flag",
		id, pid, qty, price, note, flag,
	)
}

// execMergeParents refreshes staging with a mix of matched (update/delete/skip)
// and unmatched (insert/skip) rows, then executes MERGE INTO parents.
func (s *dmlSession) execMergeParents(plainExec, idxExec dmlExec, parentIDs []int64) (bool, error) {
	if ok, err := s.execBoth(plainExec, idxExec, "DELETE FROM staging", false); err != nil || !ok {
		return ok, err
	}
	used := make(map[int64]bool)
	ops := []string{"update", "delete", "skip"}
	var tuples []string
	for i := 0; i < 2 && len(parentIDs) > 0; i++ {
		id := parentIDs[s.gen.rng.IntN(len(parentIDs))]
		if used[id] {
			continue
		}
		used[id] = true
		op := ops[s.gen.rng.IntN(len(ops))]
		// Avoid DELETE inside MERGE on parents when RESTRICT would reject if we want
		// MERGE updates/inserts to mostly succeed, while still exercising RESTRICT ~25% of the time.
		if op == "delete" && s.fkAction == "RESTRICT" && s.gen.rng.IntN(4) != 0 {
			op = "update"
		}
		tuples = append(tuples, fmt.Sprintf("(%d, NULL, %s, %s, %s, %s, %s)",
			id, s.randSmallInt(true), s.randSmallInt(true), s.randShortString(true), s.randBool(true), quoteSQLString(op)))
	}
	// Add 1-2 unmatched rows (insert or skip).
	for i := 0; i < 2; i++ {
		id := s.nextExplicitID
		s.nextExplicitID++
		op := "insert"
		if i == 1 && s.gen.rng.IntN(3) == 0 {
			op = "skip"
		}
		tuples = append(tuples, fmt.Sprintf("(%d, NULL, %s, %s, %s, %s, %s)",
			id, s.randSmallInt(true), s.randSmallInt(true), s.randShortString(true), s.randBool(true), quoteSQLString(op)))
	}
	if len(tuples) == 0 {
		return true, nil
	}
	insertStmt := "INSERT INTO staging (src_id, ref_id, a, b, txt, flg, op) VALUES " + strings.Join(tuples, ", ")
	if ok, err := s.execBoth(plainExec, idxExec, insertStmt, true); err != nil || !ok {
		return ok, err
	}

	mergeStmt := "MERGE INTO parents AS p USING staging AS s ON p.id = s.src_id " +
		"WHEN MATCHED AND s.op = 'skip' THEN DO NOTHING " +
		"WHEN MATCHED AND s.op = 'delete' THEN DELETE " +
		"WHEN MATCHED THEN UPDATE SET grp = s.a, val = s.b, label = s.txt, active = s.flg " +
		"WHEN NOT MATCHED AND s.op = 'skip' THEN DO NOTHING " +
		"WHEN NOT MATCHED THEN INSERT (id, grp, val, label, active) VALUES (s.src_id, s.a, s.b, s.txt, s.flg)"
	return s.execBoth(plainExec, idxExec, mergeStmt, true)
}

// execMergeChildren refreshes staging and executes MERGE INTO children,
// alternating between explicit ID inserts and SERIAL/IDENTITY auto-generated IDs.
func (s *dmlSession) execMergeChildren(plainExec, idxExec dmlExec, parentIDs, childIDs []int64) (bool, error) {
	if ok, err := s.execBoth(plainExec, idxExec, "DELETE FROM staging", false); err != nil || !ok {
		return ok, err
	}
	used := make(map[int64]bool)
	ops := []string{"update", "delete", "skip"}
	var tuples []string
	for i := 0; i < 2 && len(childIDs) > 0; i++ {
		id := childIDs[s.gen.rng.IntN(len(childIDs))]
		if used[id] {
			continue
		}
		used[id] = true
		op := ops[s.gen.rng.IntN(len(ops))]
		pid := s.pickParentIDLiteral(parentIDs, true, false)
		tuples = append(tuples, fmt.Sprintf("(%d, %s, %s, %s, %s, %s, %s)",
			id, pid, s.randSmallInt(true), s.randSmallInt(true), s.randShortString(true), s.randBool(true), quoteSQLString(op)))
	}
	for i := 0; i < 2; i++ {
		id := s.nextExplicitID
		s.nextExplicitID++
		op := "insert"
		if i == 1 && s.gen.rng.IntN(3) == 0 {
			op = "skip"
		}
		pid := s.pickParentIDLiteral(parentIDs, true, false)
		tuples = append(tuples, fmt.Sprintf("(%d, %s, %s, %s, %s, %s, %s)",
			id, pid, s.randSmallInt(true), s.randSmallInt(true), s.randShortString(true), s.randBool(true), quoteSQLString(op)))
	}
	insertStmt := "INSERT INTO staging (src_id, ref_id, a, b, txt, flg, op) VALUES " + strings.Join(tuples, ", ")
	if ok, err := s.execBoth(plainExec, idxExec, insertStmt, true); err != nil || !ok {
		return ok, err
	}

	var insertClause string
	if s.gen.rng.IntN(2) == 0 {
		// Omit id to exercise SERIAL / IDENTITY PK generation inside MERGE!
		insertClause = "WHEN NOT MATCHED THEN INSERT (parent_id, qty, price, note, flag) VALUES (s.ref_id, s.a, s.b, s.txt, s.flg)"
	} else {
		insertClause = "WHEN NOT MATCHED THEN INSERT (id, parent_id, qty, price, note, flag) VALUES (s.src_id, s.ref_id, s.a, s.b, s.txt, s.flg)"
	}
	mergeStmt := "MERGE INTO children AS c USING staging AS s ON c.id = s.src_id " +
		"WHEN MATCHED AND s.op = 'skip' THEN DO NOTHING " +
		"WHEN MATCHED AND s.op = 'delete' THEN DELETE " +
		"WHEN MATCHED THEN UPDATE SET parent_id = s.ref_id, qty = s.a, price = s.b, note = s.txt, flag = s.flg " +
		"WHEN NOT MATCHED AND s.op = 'skip' THEN DO NOTHING " +
		insertClause
	return s.execBoth(plainExec, idxExec, mergeStmt, true)
}

func (s *dmlSession) runOneDML(plainExec, idxExec dmlExec, inTx bool, forcedOp int) (bool, error) {
	// Query current IDs through plainExec itself so inside a transaction we see
	// uncommitted inserts/deletes on the same connection without opening a second
	// pooled connection.
	parentIDs, err := s.queryInt64IDs(plainExec, "parents")
	if err != nil {
		return false, err
	}
	childIDs, err := s.queryInt64IDs(plainExec, "children")
	if err != nil {
		return false, err
	}

	op := forcedOp
	if op < 0 {
		op = s.gen.rng.IntN(10)
	}
	switch op {
	case 0:
		return s.execBoth(plainExec, idxExec, s.genParentInsert(s.gen.rng.IntN(3) == 0), true)
	case 1:
		return s.execBoth(plainExec, idxExec, s.genChildInsert(parentIDs, s.gen.rng.IntN(3) == 0, !inTx), true)
	case 2:
		return s.execBoth(plainExec, idxExec, s.genParentUpdate(parentIDs), true)
	case 3:
		return s.execBoth(plainExec, idxExec, s.genChildUpdate(parentIDs, childIDs), true)
	case 4:
		return s.execBoth(plainExec, idxExec, s.genParentDelete(parentIDs), true)
	case 5:
		return s.execBoth(plainExec, idxExec, s.genChildDelete(childIDs), true)
	case 6:
		return s.execBoth(plainExec, idxExec, s.genParentUpsert(parentIDs), true)
	case 7:
		return s.execBoth(plainExec, idxExec, s.genChildUpsert(parentIDs, childIDs), true)
	case 8:
		return s.execMergeParents(plainExec, idxExec, parentIDs)
	default:
		return s.execMergeChildren(plainExec, idxExec, parentIDs, childIDs)
	}
}

func (s *dmlSession) runTxBlock(commit bool) error {
	s.history = append(s.history, "BEGIN")
	txP, err := s.plainDB.Begin()
	if err != nil {
		return fmt.Errorf("seed=0x%016x begin plain tx: %w", s.seed, err)
	}
	txI, err := s.indexedDB.Begin()
	if err != nil {
		_ = txP.Rollback()
		return fmt.Errorf("seed=0x%016x begin indexed tx: %w", s.seed, err)
	}

	steps := 2 + s.gen.rng.IntN(2)
	aborted := false
	for i := 0; i < steps; i++ {
		ok, err := s.runOneDML(txP, txI, true, -1)
		if err != nil {
			_ = txP.Rollback()
			_ = txI.Rollback()
			return err
		}
		if !ok {
			// Statement failed identically on both (e.g., FK RESTRICT); roll back both cleanly.
			aborted = true
			break
		}
	}

	if commit && !aborted {
		s.history = append(s.history, "COMMIT")
		errP := txP.Commit()
		errI := txI.Commit()
		if (errP == nil) != (errI == nil) {
			return s.discrepancy("DML-TxCommit", []string{"COMMIT"}, fmt.Sprintf("commit parity mismatch: plain=%v indexed=%v", errP, errI))
		}
		if errP != nil {
			return fmt.Errorf("seed=0x%016x commit failed on both: %w", s.seed, errP)
		}
		return nil
	}

	s.history = append(s.history, "ROLLBACK")
	errP := txP.Rollback()
	errI := txI.Rollback()
	if errP != nil || errI != nil {
		return s.discrepancy("DML-TxRollback", []string{"ROLLBACK"}, fmt.Sprintf("rollback error: plain=%v indexed=%v", errP, errI))
	}
	return nil
}

// verifyTableParity asserts full row-for-row parity between plainDB and indexedDB.
func (s *dmlSession) verifyTableParity() error {
	for _, tbl := range []Table{s.parentsTbl, s.childrenTbl} {
		q := fmt.Sprintf("SELECT %s FROM %s ORDER BY id ASC", projectionList(tbl, false), tbl.Name)
		_, rP, err := queryRows(s.plainDB, q)
		if err != nil {
			return s.discrepancy("DML-TableParity", []string{q}, fmt.Sprintf("plain query error: %v", err))
		}
		_, rI, err := queryRows(s.indexedDB, q)
		if err != nil {
			return s.discrepancy("DML-TableParity", []string{q}, fmt.Sprintf("indexed query error: %v", err))
		}
		if ok, detail := orderedEqual(rP, rI); !ok {
			return s.discrepancy("DML-TableParity", []string{q}, fmt.Sprintf("table %s mismatch: %s", tbl.Name, detail))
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
			_, rP, err := queryRows(s.plainDB, q)
			if err != nil {
				return s.discrepancy("DML-DQP", []string{q}, fmt.Sprintf("plain query error: %v", err))
			}
			_, rI, err := queryRows(s.indexedDB, q)
			if err != nil {
				return s.discrepancy("DML-DQP", []string{q}, fmt.Sprintf("indexed query error: %v", err))
			}
			if ok, detail := multisetEqual(rP, rI); !ok {
				return s.discrepancy("DML-DQP", []string{q}, detail)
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
		mapP := make(map[string]*groupAgg)
		if err := mergeGroupRows(mapP, rawP, groupCol.Type); err != nil {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, fmt.Sprintf("plain group parse: %v", err))
		}
		mapI := make(map[string]*groupAgg)
		if err := mergeGroupRows(mapI, rawI, groupCol.Type); err != nil {
			return s.discrepancy("DML-DQP-GroupBy", []string{qGB}, fmt.Sprintf("indexed group parse: %v", err))
		}
		if ok, detail := groupMapsEqual(mapP, mapI); !ok {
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
		_, rP, err := queryRows(s.plainDB, qJoin)
		if err != nil {
			return s.discrepancy("DML-DQP-"+joinType, []string{qJoin}, fmt.Sprintf("plain join error: %v", err))
		}
		_, rI, err := queryRows(s.indexedDB, qJoin)
		if err != nil {
			return s.discrepancy("DML-DQP-"+joinType, []string{qJoin}, fmt.Sprintf("indexed join error: %v", err))
		}
		if ok, detail := multisetEqual(rP, rI); !ok {
			return s.discrepancy("DML-DQP-"+joinType, []string{qJoin}, detail)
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
		plainDDL:       plainDDL,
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
