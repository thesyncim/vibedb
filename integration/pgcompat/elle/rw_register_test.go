package elle

import (
	"testing"

	"github.com/thesyncim/vibekit/histcheck"
)

func rwRd(k, val, ver int) RWOp {
	return RWOp{Kind: RWOpRead, Key: k, Value: val, Version: ver, Observed: true}
}

func rwWr(k, prevVal, prevVer, newVal, newVer int) RWOp {
	return RWOp{Kind: RWOpWrite, Key: k, PrevValue: prevVal, PrevVersion: prevVer, Value: newVal, Version: newVer, Observed: true}
}

func TestCheckRWRegisterValidAndAnomalies(t *testing.T) {
	t.Run("serial_chain", func(t *testing.T) {
		txns := []RWTxn{
			{ID: 1, Outcome: OutcomeOK, Ops: []RWOp{rwWr(1, 0, 0, 10, 1), rwWr(2, 0, 0, 20, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []RWOp{rwRd(1, 10, 1), rwWr(1, 10, 1, 11, 2), rwRd(2, 20, 1)}},
			{ID: 3, Outcome: OutcomeFail, Ops: []RWOp{rwWr(1, 11, 2, 999, 3)}},
		}
		final := map[int]RWFinalState{1: {11, 2}, 2: {20, 1}}
		res := CheckRWRegister(txns, final)
		if !res.Valid {
			t.Fatalf("expected valid history, got:\n%s", res.FormatAnomalies())
		}
		hres, ran, err := CrossCheckRWHistcheck(txns, final)
		if err != nil || !ran || len(hres.Violations) != 0 {
			t.Fatalf("expected clean histcheck, ran=%v err=%v violations=%v", ran, err, hres.Violations)
		}
	})

	t.Run("lost_update_forked_version", func(t *testing.T) {
		txns := []RWTxn{
			{ID: 1, Outcome: OutcomeOK, Ops: []RWOp{rwWr(1, 0, 0, 10, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []RWOp{rwWr(1, 0, 0, 20, 1)}},
		}
		res := CheckRWRegister(txns, nil)
		if !res.HasAnomaly(AnomalyLostAppend) {
			t.Fatalf("expected lost-append fork, got:\n%s", res.FormatAnomalies())
		}
		if _, ran, _ := CrossCheckRWHistcheck(txns, nil); ran {
			t.Fatalf("expected histcheck skipped on forked version order")
		}
	})

	t.Run("write_skew_cross_checked_by_histcheck", func(t *testing.T) {
		txns := []RWTxn{
			{ID: 1, Outcome: OutcomeOK, Ops: []RWOp{rwRd(2, 0, 0), rwWr(1, 0, 0, 10, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []RWOp{rwRd(1, 0, 0), rwWr(2, 0, 0, 20, 1)}},
		}
		final := map[int]RWFinalState{1: {10, 1}, 2: {20, 1}}
		res := CheckRWRegister(txns, final)
		if !res.HasAnomaly(AnomalyG2Item) {
			t.Fatalf("expected G2-item, got:\n%s", res.FormatAnomalies())
		}
		hres, ran, err := CrossCheckRWHistcheck(txns, final)
		if err != nil || !ran {
			t.Fatalf("expected histcheck to run, ran=%v err=%v", ran, err)
		}
		if !hres.Has(histcheck.NonSerializable) {
			t.Fatalf("expected histcheck NonSerializable, got %+v", hres)
		}
	})

	t.Run("g1a_aborted_read", func(t *testing.T) {
		txns := []RWTxn{
			{ID: 1, Outcome: OutcomeFail, Ops: []RWOp{rwWr(1, 0, 0, 42, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []RWOp{rwRd(1, 42, 1)}},
		}
		res := CheckRWRegister(txns, nil)
		if !res.HasAnomaly(AnomalyG1a) {
			t.Fatalf("expected G1a, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("g0_dirty_write", func(t *testing.T) {
		txns := []RWTxn{
			{ID: 1, Outcome: OutcomeOK, Ops: []RWOp{rwWr(1, 0, 0, 1, 1), rwWr(2, 20, 1, 10, 2)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []RWOp{rwWr(2, 0, 0, 20, 1), rwWr(1, 1, 1, 2, 2)}},
		}
		res := CheckRWRegister(txns, nil)
		if !res.HasAnomaly(AnomalyG0) {
			t.Fatalf("expected G0, got:\n%s", res.FormatAnomalies())
		}
	})
}
