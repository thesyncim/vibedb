package crashchaos

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

func envOrEmpty(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

type accountRow struct {
	id        int64
	balance   int64
	version   int64
	updatedBy string
}

type ledgerRow struct {
	txnID  int64
	fromID int64
	toID   int64
	amount int64
	note   string
}

type wideRow struct {
	id  int64
	grp int64
	val int64
	tag string
}

// verifyAll connects to a freshly restarted server (with zero concurrent
// writers) and verifies:
//  1. Zero lost acknowledged commits (every fsynced witness txn is present).
//  2. Zero resurrected acknowledged deletes.
//  3. Zero torn/partial/uncommitted writes (exact global balance conservation,
//     exact per-account balance and version replay from ledger, zero orphaned
//     cross-storage ledger entries, whole-batch atomicity on col_wide).
//  4. 100% SQL parity across full scans, aggregate queries, grouped
//     aggregations, and point lookups on both Document and USING columnar tables.
func verifyAll(ctx context.Context, addr string, cfg Config, records []WitnessRecord, rep *Report) error {
	wc, err := dialWire(ctx, addr, "regress", "postgres", "crashchaos-verify")
	if err != nil {
		return fmt.Errorf("dial verify: %w", err)
	}
	defer wc.close()

	// Reset counters to reflect latest verified witness snapshot.
	rep.AckedTransfersDoc = 0
	rep.AckedTransfersCol = 0
	rep.AckedTransfersCross = 0
	rep.AckedEphemeralIns = 0
	rep.AckedEphemeralDel = 0
	rep.AckedWideBatchIns = 0
	rep.AckedWideRowUpd = 0
	rep.AckedWideRowDel = 0
	rep.TotalAckedTxns = 0

	ackedDocTx := make(map[int64]WitnessRecord)
	ackedColTx := make(map[int64]WitnessRecord)
	ackedCrossTx := make(map[int64]WitnessRecord)

	docEphIns := make(map[int64]string)
	docEphDelAck := make(map[int64]bool)
	docEphDelIntent := make(map[int64]bool)

	colEphIns := make(map[int64]string)
	colEphDelAck := make(map[int64]bool)
	colEphDelIntent := make(map[int64]bool)

	var wideBatches []WitnessRecord
	wideUpdAck := make(map[int64]int64) // rowID -> sum of acked deltas
	wideUpdIntent := make(map[int64]int64)
	wideDelAck := make(map[int64]bool)
	wideDelIntent := make(map[int64]bool)

	for _, r := range records {
		switch r.Kind {
		case KindTransfer:
			rep.TotalAckedTxns++
			switch r.Storage {
			case StorageDoc:
				rep.AckedTransfersDoc++
				ackedDocTx[r.TxnID] = r
			case StorageCol:
				rep.AckedTransfersCol++
				ackedColTx[r.TxnID] = r
			case StorageCross:
				rep.AckedTransfersCross++
				ackedCrossTx[r.TxnID] = r
			}
		case KindEphemeralIns:
			rep.TotalAckedTxns++
			rep.AckedEphemeralIns++
			if r.Storage == StorageDoc {
				docEphIns[r.RowID] = r.Payload
			} else {
				colEphIns[r.RowID] = r.Payload
			}
		case KindEphemeralDel:
			rep.TotalAckedTxns++
			rep.AckedEphemeralDel++
			if r.Storage == StorageDoc {
				docEphDelAck[r.RowID] = true
			} else {
				colEphDelAck[r.RowID] = true
			}
		case KindIntentEphDel:
			if r.Storage == StorageDoc {
				docEphDelIntent[r.RowID] = true
			} else {
				colEphDelIntent[r.RowID] = true
			}
		case KindWideBatchIns:
			rep.TotalAckedTxns++
			rep.AckedWideBatchIns++
			wideBatches = append(wideBatches, r)
		case KindWideRowUpd:
			rep.TotalAckedTxns++
			rep.AckedWideRowUpd++
			wideUpdAck[r.RowID] += r.Delta
		case KindIntentWideUpd:
			wideUpdIntent[r.RowID] += r.Delta
		case KindWideRowDel:
			rep.TotalAckedTxns++
			rep.AckedWideRowDel++
			wideDelAck[r.RowID] = true
		case KindIntentWideDel:
			wideDelIntent[r.RowID] = true
		}
	}

	// 1. Read accounts & ledgers from BOTH Document and Columnar tables.
	docAccts, err := scanAccounts(ctx, wc, cfg, "doc_accounts")
	if err != nil {
		return err
	}
	colAccts, err := scanAccounts(ctx, wc, cfg, "col_accounts")
	if err != nil {
		return err
	}
	if len(docAccts) != cfg.NumAccounts {
		rep.TornWrites++
		return fmt.Errorf("doc_accounts row count=%d, want %d", len(docAccts), cfg.NumAccounts)
	}
	if len(colAccts) != cfg.NumAccounts {
		rep.TornWrites++
		return fmt.Errorf("col_accounts row count=%d, want %d", len(colAccts), cfg.NumAccounts)
	}

	docLedger, err := scanLedger(ctx, wc, cfg, "doc_ledger")
	if err != nil {
		return err
	}
	colLedger, err := scanLedger(ctx, wc, cfg, "col_ledger")
	if err != nil {
		return err
	}
	rep.DocLedgerRowsFinal = len(docLedger)
	rep.ColLedgerRowsFinal = len(colLedger)

	// 2. Conservation sum check (global + per-account replay!).
	var docSum, colSum int64
	for _, a := range docAccts {
		docSum += a.balance
	}
	for _, a := range colAccts {
		colSum += a.balance
	}
	rep.DocBalanceSumFinal = docSum
	rep.ColBalanceSumFinal = colSum
	if docSum+colSum != rep.ExpectedTotalBalance {
		rep.TornWrites++
		return fmt.Errorf("GLOBAL CONSERVATION VIOLATED: doc=%d col=%d total=%d want=%d",
			docSum, colSum, docSum+colSum, rep.ExpectedTotalBalance)
	}

	// Replay every ledger row to compute expected balance & version per account.
	expDocBal := make(map[int64]int64, cfg.NumAccounts)
	expDocVer := make(map[int64]int64, cfg.NumAccounts)
	expColBal := make(map[int64]int64, cfg.NumAccounts)
	expColVer := make(map[int64]int64, cfg.NumAccounts)
	for id := int64(1); id <= int64(cfg.NumAccounts); id++ {
		expDocBal[id] = cfg.InitialBalance
		expColBal[id] = cfg.InitialBalance
	}

	docCross := make(map[int64]ledgerRow)
	colCross := make(map[int64]ledgerRow)
	docByTxn := make(map[int64]ledgerRow, len(docLedger))
	colByTxn := make(map[int64]ledgerRow, len(colLedger))

	for _, l := range docLedger {
		if _, dup := docByTxn[l.txnID]; dup {
			rep.TornWrites++
			return fmt.Errorf("duplicate txn_id=%d in doc_ledger", l.txnID)
		}
		docByTxn[l.txnID] = l
		switch l.note {
		case "doc":
			expDocBal[l.fromID] -= l.amount
			expDocBal[l.toID] += l.amount
			expDocVer[l.fromID]++
			expDocVer[l.toID]++
		case "cross_d2c":
			docCross[l.txnID] = l
			expDocBal[l.fromID] -= l.amount
			expDocVer[l.fromID]++
		case "cross_c2d":
			docCross[l.txnID] = l
			expDocBal[l.toID] += l.amount
			expDocVer[l.toID]++
		default:
			rep.TornWrites++
			return fmt.Errorf("corrupt doc_ledger note=%q txn_id=%d", l.note, l.txnID)
		}
	}
	for _, l := range colLedger {
		if _, dup := colByTxn[l.txnID]; dup {
			rep.TornWrites++
			return fmt.Errorf("duplicate txn_id=%d in col_ledger", l.txnID)
		}
		colByTxn[l.txnID] = l
		switch l.note {
		case "col":
			expColBal[l.fromID] -= l.amount
			expColBal[l.toID] += l.amount
			expColVer[l.fromID]++
			expColVer[l.toID]++
		case "cross_d2c":
			colCross[l.txnID] = l
			expColBal[l.toID] += l.amount
			expColVer[l.toID]++
		case "cross_c2d":
			colCross[l.txnID] = l
			expColBal[l.fromID] -= l.amount
			expColVer[l.fromID]++
		default:
			rep.TornWrites++
			return fmt.Errorf("corrupt col_ledger note=%q txn_id=%d", l.note, l.txnID)
		}
	}

	// Zero orphaned cross-storage ledger entries!
	for tid, dl := range docCross {
		cl, ok := colCross[tid]
		if !ok {
			rep.TornWrites++
			return fmt.Errorf("ORPHANED cross txn_id=%d: present in doc_ledger (%+v) missing in col_ledger", tid, dl)
		}
		if cl != dl {
			rep.TornWrites++
			return fmt.Errorf("TORN cross txn_id=%d: doc_ledger=%+v col_ledger=%+v", tid, dl, cl)
		}
	}
	for tid, cl := range colCross {
		if _, ok := docCross[tid]; !ok {
			rep.TornWrites++
			return fmt.Errorf("ORPHANED cross txn_id=%d: present in col_ledger (%+v) missing in doc_ledger", tid, cl)
		}
	}

	// Per-account exact balance AND version check!
	for _, a := range docAccts {
		if a.balance != expDocBal[a.id] || a.version != expDocVer[a.id] {
			rep.TornWrites++
			return fmt.Errorf("doc_accounts[%d] mismatch: got=(bal=%d ver=%d) want=(bal=%d ver=%d)",
				a.id, a.balance, a.version, expDocBal[a.id], expDocVer[a.id])
		}
	}
	for _, a := range colAccts {
		if a.balance != expColBal[a.id] || a.version != expColVer[a.id] {
			rep.TornWrites++
			return fmt.Errorf("col_accounts[%d] mismatch: got=(bal=%d ver=%d) want=(bal=%d ver=%d)",
				a.id, a.balance, a.version, expColBal[a.id], expColVer[a.id])
		}
	}

	// 3. Zero lost acknowledged transfers!
	for tid, w := range ackedDocTx {
		l, ok := docByTxn[tid]
		if !ok {
			rep.LostCommits++
			return fmt.Errorf("LOST acked doc transfer txn_id=%d: %+v", tid, w)
		}
		if l.fromID != w.FromID || l.toID != w.ToID || l.amount != w.Amount || l.note != "doc" {
			rep.TornWrites++
			return fmt.Errorf("CORRUPT acked doc transfer txn_id=%d: db=%+v witness=%+v", tid, l, w)
		}
	}
	for tid, w := range ackedColTx {
		l, ok := colByTxn[tid]
		if !ok {
			rep.LostCommits++
			return fmt.Errorf("LOST acked col transfer txn_id=%d: %+v", tid, w)
		}
		if l.fromID != w.FromID || l.toID != w.ToID || l.amount != w.Amount || l.note != "col" {
			rep.TornWrites++
			return fmt.Errorf("CORRUPT acked col transfer txn_id=%d: db=%+v witness=%+v", tid, l, w)
		}
	}
	for tid, w := range ackedCrossTx {
		dl, okD := docByTxn[tid]
		cl, okC := colByTxn[tid]
		if !okD || !okC {
			rep.LostCommits++
			return fmt.Errorf("LOST acked cross transfer txn_id=%d: in_doc=%t in_col=%t witness=%+v", tid, okD, okC, w)
		}
		wantNote := "cross_d2c"
		wantAmt := w.Amount
		wantFrom, wantTo := w.FromID, w.ToID
		if w.Amount < 0 {
			wantNote = "cross_c2d"
			wantAmt = -w.Amount
			wantFrom, wantTo = w.ToID, w.FromID
		}
		if dl.note != wantNote || dl.fromID != wantFrom || dl.toID != wantTo || dl.amount != wantAmt || cl != dl {
			rep.TornWrites++
			return fmt.Errorf("CORRUPT acked cross transfer txn_id=%d: doc=%+v col=%+v witness=%+v", tid, dl, cl, w)
		}
	}

	// 4. Verify ephemeral inserts & deletes on BOTH Document and Columnar!
	if err := verifyEphemeral(ctx, wc, cfg, "doc_ephemeral", docEphIns, docEphDelAck, docEphDelIntent, rep); err != nil {
		return err
	}
	if err := verifyEphemeral(ctx, wc, cfg, "col_ephemeral", colEphIns, colEphDelAck, colEphDelIntent, rep); err != nil {
		return err
	}

	// 5. Verify col_wide batches, updates, deletes, and unacked-batch atomicity!
	wideRows, err := scanWide(ctx, wc, cfg, "col_wide")
	if err != nil {
		return err
	}
	rep.WideRowsFinal = len(wideRows)
	wideByID := make(map[int64]wideRow, len(wideRows))
	for _, r := range wideRows {
		if _, dup := wideByID[r.id]; dup {
			rep.TornWrites++
			return fmt.Errorf("duplicate id=%d in col_wide", r.id)
		}
		wideByID[r.id] = r
	}

	batchIDSeen := make(map[int64]bool)
	for _, wb := range wideBatches {
		for i := int64(0); i < wb.Count; i++ {
			id := wb.StartID + i
			batchIDSeen[id] = true
			got, exists := wideByID[id]
			if wideDelAck[id] {
				if exists {
					rep.TornWrites++
					return fmt.Errorf("RESURRECTED acked delete in col_wide id=%d row=%+v", id, got)
				}
				continue
			}
			if !exists {
				if wideDelIntent[id] {
					continue // ambiguous in-flight delete may have committed
				}
				rep.LostCommits++
				return fmt.Errorf("LOST acked col_wide row id=%d (batch txn_id=%d start=%d count=%d)", id, wb.TxnID, wb.StartID, wb.Count)
			}
			wantGrp := id % 7
			if got.grp != wantGrp || got.tag != wb.Tag {
				rep.TornWrites++
				return fmt.Errorf("CORRUPT col_wide row id=%d: got=%+v want grp=%d tag=%q", id, got, wantGrp, wb.Tag)
			}
			baseVal := wb.ValBase + i
			minVal := baseVal + wideUpdAck[id]
			maxVal := baseVal + wideUpdIntent[id]
			if maxVal < minVal {
				maxVal = minVal
			}
			if got.val < minVal || got.val > maxVal {
				rep.TornWrites++
				return fmt.Errorf("CORRUPT col_wide val id=%d: got=%d want in [%d, %d] (base=%d ackDelta=%d intentDelta=%d)",
					id, got.val, minVal, maxVal, baseVal, wideUpdAck[id], wideUpdIntent[id])
			}
		}
	}
	// Check any unacked wide batch rows in DB: must be an entire batch (no partial batch)!
	unackedByTag := make(map[string]int)
	unackedTagAnyDel := make(map[string]bool)
	for _, r := range wideRows {
		if !batchIDSeen[r.id] {
			unackedByTag[r.tag]++
			if wideDelIntent[r.id] {
				unackedTagAnyDel[r.tag] = true
			}
		}
	}
	for tag, cnt := range unackedByTag {
		if !unackedTagAnyDel[tag] && cnt != cfg.WideBatchRows {
			rep.TornWrites++
			return fmt.Errorf("PARTIAL/TORN unacked col_wide batch tag=%q: got %d rows, want %d", tag, cnt, cfg.WideBatchRows)
		}
	}

	// 6. 100% SQL parity on post-crash scans, aggregations, grouped queries, and point lookups!
	if err := verifyAccountParity(ctx, wc, cfg, "doc_accounts", docAccts, rep); err != nil {
		return err
	}
	if err := verifyAccountParity(ctx, wc, cfg, "col_accounts", colAccts, rep); err != nil {
		return err
	}
	if err := verifyLedgerParity(ctx, wc, cfg, "doc_ledger", docLedger, rep); err != nil {
		return err
	}
	if err := verifyLedgerParity(ctx, wc, cfg, "col_ledger", colLedger, rep); err != nil {
		return err
	}
	if err := verifyWideParity(ctx, wc, cfg, wideRows, rep); err != nil {
		return err
	}
	return nil
}

func verifyEphemeral(
	ctx context.Context,
	wc *wireConn,
	cfg Config,
	tbl string,
	ins map[int64]string,
	delAck map[int64]bool,
	delIntent map[int64]bool,
	rep *Report,
) error {
	res, err := execMustOK(ctx, wc, cfg.QueryTimeout, fmt.Sprintf(`SELECT id, payload FROM %s ORDER BY id`, tbl))
	if err != nil {
		return err
	}
	got := make(map[int64]string, len(res.Rows))
	for _, row := range res.Rows {
		id, err := mustInt64(row[0], tbl+".id")
		if err != nil {
			return err
		}
		if _, dup := got[id]; dup {
			rep.TornWrites++
			return fmt.Errorf("duplicate id=%d in %s", id, tbl)
		}
		got[id] = row[1]
	}

	for id, payload := range ins {
		if delAck[id] {
			if _, exists := got[id]; exists {
				rep.TornWrites++
				return fmt.Errorf("RESURRECTED acked delete %s id=%d", tbl, id)
			}
			continue
		}
		gotPayload, exists := got[id]
		if !exists {
			if delIntent[id] {
				continue
			}
			rep.LostCommits++
			return fmt.Errorf("LOST acked insert %s id=%d", tbl, id)
		}
		if gotPayload != payload {
			rep.TornWrites++
			return fmt.Errorf("CORRUPT payload %s id=%d: got=%q want=%q", tbl, id, gotPayload, payload)
		}
	}

	// Parity check: COUNT(*) == len(got)
	cntRes, err := execMustOK(ctx, wc, cfg.QueryTimeout, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, tbl))
	if err != nil {
		return err
	}
	cnt, err := mustInt64(cntRes.Rows[0][0], tbl+".count")
	if err != nil {
		return err
	}
	if int(cnt) != len(got) {
		rep.ParityMismatches++
		return fmt.Errorf("SQL PARITY MISMATCH %s COUNT(*)=%d scan=%d", tbl, cnt, len(got))
	}
	return nil
}

func scanAccounts(ctx context.Context, wc *wireConn, cfg Config, tbl string) ([]accountRow, error) {
	res, err := execMustOK(ctx, wc, cfg.QueryTimeout, fmt.Sprintf(`SELECT id, balance, version, updated_by FROM %s ORDER BY id`, tbl))
	if err != nil {
		return nil, err
	}
	out := make([]accountRow, 0, len(res.Rows))
	for _, r := range res.Rows {
		id, err := mustInt64(r[0], tbl+".id")
		if err != nil {
			return nil, err
		}
		bal, err := mustInt64(r[1], tbl+".balance")
		if err != nil {
			return nil, err
		}
		ver, err := mustInt64(r[2], tbl+".version")
		if err != nil {
			return nil, err
		}
		out = append(out, accountRow{id: id, balance: bal, version: ver, updatedBy: r[3]})
	}
	return out, nil
}

func scanLedger(ctx context.Context, wc *wireConn, cfg Config, tbl string) ([]ledgerRow, error) {
	res, err := execMustOK(ctx, wc, cfg.QueryTimeout, fmt.Sprintf(`SELECT txn_id, from_id, to_id, amount, note FROM %s ORDER BY txn_id`, tbl))
	if err != nil {
		return nil, err
	}
	out := make([]ledgerRow, 0, len(res.Rows))
	for _, r := range res.Rows {
		tid, err := mustInt64(r[0], tbl+".txn_id")
		if err != nil {
			return nil, err
		}
		from, err := mustInt64(r[1], tbl+".from_id")
		if err != nil {
			return nil, err
		}
		to, err := mustInt64(r[2], tbl+".to_id")
		if err != nil {
			return nil, err
		}
		amt, err := mustInt64(r[3], tbl+".amount")
		if err != nil {
			return nil, err
		}
		out = append(out, ledgerRow{txnID: tid, fromID: from, toID: to, amount: amt, note: r[4]})
	}
	return out, nil
}

func scanWide(ctx context.Context, wc *wireConn, cfg Config, tbl string) ([]wideRow, error) {
	res, err := execMustOK(ctx, wc, cfg.QueryTimeout, fmt.Sprintf(`SELECT id, grp, val, tag FROM %s ORDER BY id`, tbl))
	if err != nil {
		return nil, err
	}
	out := make([]wideRow, 0, len(res.Rows))
	for _, r := range res.Rows {
		id, err := mustInt64(r[0], tbl+".id")
		if err != nil {
			return nil, err
		}
		grp, err := mustInt64(r[1], tbl+".grp")
		if err != nil {
			return nil, err
		}
		val, err := mustInt64(r[2], tbl+".val")
		if err != nil {
			return nil, err
		}
		out = append(out, wideRow{id: id, grp: grp, val: val, tag: r[3]})
	}
	return out, nil
}

func verifyAccountParity(ctx context.Context, wc *wireConn, cfg Config, tbl string, rows []accountRow, rep *Report) error {
	var wantSum, wantMin, wantMax int64
	for i, r := range rows {
		wantSum += r.balance
		if i == 0 || r.balance < wantMin {
			wantMin = r.balance
		}
		if i == 0 || r.balance > wantMax {
			wantMax = r.balance
		}
	}
	res, err := execMustOK(ctx, wc, cfg.QueryTimeout,
		fmt.Sprintf(`SELECT COUNT(*), SUM(balance), MIN(balance), MAX(balance) FROM %s`, tbl))
	if err != nil {
		return err
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != 4 {
		rep.ParityMismatches++
		return fmt.Errorf("unexpected agg shape on %s: %+v", tbl, res.Rows)
	}
	gotCnt, err := mustInt64(res.Rows[0][0], tbl+".cnt")
	if err != nil {
		return err
	}
	gotSum, err := mustInt64(res.Rows[0][1], tbl+".sum")
	if err != nil {
		return err
	}
	gotMin, err := mustInt64(res.Rows[0][2], tbl+".min")
	if err != nil {
		return err
	}
	gotMax, err := mustInt64(res.Rows[0][3], tbl+".max")
	if err != nil {
		return err
	}
	if int(gotCnt) != len(rows) || gotSum != wantSum || gotMin != wantMin || gotMax != wantMax {
		rep.ParityMismatches++
		return fmt.Errorf("SQL PARITY MISMATCH %s agg got=(%d,%d,%d,%d) scan=(%d,%d,%d,%d)",
			tbl, gotCnt, gotSum, gotMin, gotMax, len(rows), wantSum, wantMin, wantMax)
	}

	// Point lookup parity for every account!
	for _, want := range rows {
		pr, err := execMustOK(ctx, wc, cfg.QueryTimeout,
			fmt.Sprintf(`SELECT balance, version, updated_by FROM %s WHERE id = %d`, tbl, want.id))
		if err != nil {
			return err
		}
		if len(pr.Rows) != 1 {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH %s point id=%d rows=%d", tbl, want.id, len(pr.Rows))
		}
		bal, _ := strconv.ParseInt(pr.Rows[0][0], 10, 64)
		ver, _ := strconv.ParseInt(pr.Rows[0][1], 10, 64)
		if bal != want.balance || ver != want.version || pr.Rows[0][2] != want.updatedBy {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH %s point id=%d got=(%d,%d,%q) scan=(%d,%d,%q)",
				tbl, want.id, bal, ver, pr.Rows[0][2], want.balance, want.version, want.updatedBy)
		}
	}
	return nil
}

func verifyLedgerParity(ctx context.Context, wc *wireConn, cfg Config, tbl string, rows []ledgerRow, rep *Report) error {
	var wantSum int64
	for _, r := range rows {
		wantSum += r.amount
	}
	res, err := execMustOK(ctx, wc, cfg.QueryTimeout, fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM %s`, tbl))
	if err != nil {
		return err
	}
	gotCnt, err := mustInt64(res.Rows[0][0], tbl+".cnt")
	if err != nil {
		return err
	}
	var gotSum int64
	if len(rows) > 0 && !res.Nulls[0][1] {
		gotSum, err = mustInt64(res.Rows[0][1], tbl+".sum")
		if err != nil {
			return err
		}
	}
	if int(gotCnt) != len(rows) || gotSum != wantSum {
		rep.ParityMismatches++
		return fmt.Errorf("SQL PARITY MISMATCH %s agg got=(%d,%d) scan=(%d,%d)", tbl, gotCnt, gotSum, len(rows), wantSum)
	}

	// Point-lookup parity on first, middle, and last 3 rows.
	for _, idx := range sampleIndices(len(rows)) {
		want := rows[idx]
		pr, err := execMustOK(ctx, wc, cfg.QueryTimeout,
			fmt.Sprintf(`SELECT from_id, to_id, amount, note FROM %s WHERE txn_id = %d`, tbl, want.txnID))
		if err != nil {
			return err
		}
		if len(pr.Rows) != 1 {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH %s point txn_id=%d rows=%d", tbl, want.txnID, len(pr.Rows))
		}
		f, _ := strconv.ParseInt(pr.Rows[0][0], 10, 64)
		t, _ := strconv.ParseInt(pr.Rows[0][1], 10, 64)
		a, _ := strconv.ParseInt(pr.Rows[0][2], 10, 64)
		if f != want.fromID || t != want.toID || a != want.amount || pr.Rows[0][3] != want.note {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH %s point txn_id=%d got=(%d,%d,%d,%q) scan=%+v",
				tbl, want.txnID, f, t, a, pr.Rows[0][3], want)
		}
	}
	return nil
}

func verifyWideParity(ctx context.Context, wc *wireConn, cfg Config, rows []wideRow, rep *Report) error {
	if len(rows) == 0 {
		cntRes, err := execMustOK(ctx, wc, cfg.QueryTimeout, `SELECT COUNT(*) FROM col_wide`)
		if err != nil {
			return err
		}
		gotCnt, err := mustInt64(cntRes.Rows[0][0], "col_wide.cnt")
		if err != nil {
			return err
		}
		if gotCnt != 0 {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH col_wide COUNT(*)=%d scan=0", gotCnt)
		}
		return nil
	}

	var wantSum, wantMin, wantMax int64
	type grpAgg struct {
		cnt int64
		sum int64
	}
	wantGrp := make(map[int64]grpAgg)
	for i, r := range rows {
		wantSum += r.val
		if i == 0 || r.val < wantMin {
			wantMin = r.val
		}
		if i == 0 || r.val > wantMax {
			wantMax = r.val
		}
		g := wantGrp[r.grp]
		g.cnt++
		g.sum += r.val
		wantGrp[r.grp] = g
	}

	res, err := execMustOK(ctx, wc, cfg.QueryTimeout, `SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM col_wide`)
	if err != nil {
		return err
	}
	gotCnt, err := mustInt64(res.Rows[0][0], "col_wide.cnt")
	if err != nil {
		return err
	}
	gotSum, err := mustInt64(res.Rows[0][1], "col_wide.sum")
	if err != nil {
		return err
	}
	gotMin, err := mustInt64(res.Rows[0][2], "col_wide.min")
	if err != nil {
		return err
	}
	gotMax, err := mustInt64(res.Rows[0][3], "col_wide.max")
	if err != nil {
		return err
	}
	if int(gotCnt) != len(rows) || gotSum != wantSum || gotMin != wantMin || gotMax != wantMax {
		rep.ParityMismatches++
		return fmt.Errorf("SQL PARITY MISMATCH col_wide agg got=(%d,%d,%d,%d) scan=(%d,%d,%d,%d)",
			gotCnt, gotSum, gotMin, gotMax, len(rows), wantSum, wantMin, wantMax)
	}

	// GROUP BY parity!
	gRes, err := execMustOK(ctx, wc, cfg.QueryTimeout, `SELECT grp, COUNT(*), SUM(val) FROM col_wide GROUP BY grp ORDER BY grp`)
	if err != nil {
		return err
	}
	if len(gRes.Rows) != len(wantGrp) {
		rep.ParityMismatches++
		return fmt.Errorf("SQL PARITY MISMATCH col_wide GROUP BY rows=%d want=%d", len(gRes.Rows), len(wantGrp))
	}
	keys := make([]int64, 0, len(wantGrp))
	for k := range wantGrp {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for i, k := range keys {
		gg, _ := mustInt64(gRes.Rows[i][0], "grp")
		gc, _ := mustInt64(gRes.Rows[i][1], "grp.cnt")
		gs, _ := mustInt64(gRes.Rows[i][2], "grp.sum")
		w := wantGrp[k]
		if gg != k || gc != w.cnt || gs != w.sum {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH col_wide GROUP BY[%d] got=(%d,%d,%d) want=(%d,%d,%d)",
				i, gg, gc, gs, k, w.cnt, w.sum)
		}
	}

	// Point-lookup parity!
	for _, idx := range sampleIndices(len(rows)) {
		want := rows[idx]
		pr, err := execMustOK(ctx, wc, cfg.QueryTimeout,
			fmt.Sprintf(`SELECT grp, val, tag FROM col_wide WHERE id = %d`, want.id))
		if err != nil {
			return err
		}
		if len(pr.Rows) != 1 {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH col_wide point id=%d rows=%d", want.id, len(pr.Rows))
		}
		g, _ := strconv.ParseInt(pr.Rows[0][0], 10, 64)
		v, _ := strconv.ParseInt(pr.Rows[0][1], 10, 64)
		if g != want.grp || v != want.val || pr.Rows[0][2] != want.tag {
			rep.ParityMismatches++
			return fmt.Errorf("SQL PARITY MISMATCH col_wide point id=%d got=(%d,%d,%q) scan=%+v",
				want.id, g, v, pr.Rows[0][2], want)
		}
	}
	return nil
}

func sampleIndices(n int) []int {
	if n == 0 {
		return nil
	}
	seen := make(map[int]bool)
	var out []int
	add := func(i int) {
		if i >= 0 && i < n && !seen[i] {
			seen[i] = true
			out = append(out, i)
		}
	}
	add(0)
	add(1)
	add(n / 4)
	add(n / 2)
	add(3 * n / 4)
	add(n - 3)
	add(n - 2)
	add(n - 1)
	sort.Ints(out)
	return out
}
