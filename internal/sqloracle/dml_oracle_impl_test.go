package sqloracle

import (
	stdsql "database/sql"
	"fmt"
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
