package elle

import (
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/histcheck"
)

func app(k, v int) Op {
	return Op{Kind: OpAppend, Key: k, Value: v}
}

func rd(k int, vals ...int) Op {
	return Op{Kind: OpRead, Key: k, List: vals, Observed: true}
}

func TestCheckListAppendValidHistories(t *testing.T) {
	t.Run("serial_chain", func(t *testing.T) {
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{rd(1), app(1, 10), app(2, 20)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{rd(1, 10), app(1, 11), rd(2, 20)}},
			{ID: 3, Outcome: OutcomeOK, Ops: []Op{rd(1, 10, 11), rd(2, 20), app(2, 21)}},
			{ID: 4, Outcome: OutcomeFail, Ops: []Op{app(1, 999)}}, // aborted write never read
		}
		res := CheckListAppend(txns, map[int][]int{1: {10, 11}, 2: {20, 21}})
		if !res.Valid {
			t.Fatalf("expected valid serial history, got:\n%s", res.FormatAnomalies())
		}
		if res.Stats.Committed != 3 || res.Stats.Failed != 1 {
			t.Fatalf("unexpected stats: %+v", res.Stats)
		}
	})

	t.Run("empty_history", func(t *testing.T) {
		res := CheckListAppend(nil, nil)
		if !res.Valid {
			t.Fatalf("expected empty history valid, got %v", res.Anomalies)
		}
	})

	t.Run("self_read_after_append", func(t *testing.T) {
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{app(1, 1), rd(1, 1), app(1, 2), rd(1, 1, 2)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{rd(1, 1, 2)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.Valid {
			t.Fatalf("expected valid self-read history, got:\n%s", res.FormatAnomalies())
		}
	})
}

func TestCheckListAppendSyntheticAnomalies(t *testing.T) {
	t.Run("G0_dirty_write", func(t *testing.T) {
		// T1 writes k1=1 before T2 writes k1=2, while T2 writes k2=20 before T1 writes k2=10.
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{app(1, 1), app(2, 10)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{app(2, 20), app(1, 2)}},
			{ID: 3, Outcome: OutcomeOK, Ops: []Op{rd(1, 1, 2), rd(2, 20, 10)}},
		}
		res := CheckListAppend(txns, nil)
		if res.Valid || !res.HasAnomaly(AnomalyG0) {
			t.Fatalf("expected G0 anomaly, got valid=%v anomalies:\n%s", res.Valid, res.FormatAnomalies())
		}
		w := res.AnomaliesMatching(AnomalyG0)[0]
		if len(w.Cycle) != 2 || !slices.Contains(w.Cycle, 1) || !slices.Contains(w.Cycle, 2) {
			t.Fatalf("expected minimal 2-txn G0 cycle [1,2], got %v", w)
		}
	})

	t.Run("G1a_aborted_read", func(t *testing.T) {
		txns := []Txn{
			{ID: 1, Outcome: OutcomeFail, Ops: []Op{app(1, 42)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{rd(1, 42)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.HasAnomaly(AnomalyG1a) {
			t.Fatalf("expected G1a anomaly, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("G1b_intermediate_read", func(t *testing.T) {
		// T1 appends 1 then 2 to key 1; T2 reads [1] (intermediate state of T1).
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{app(1, 1), app(1, 2)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{rd(1, 1)}},
			{ID: 3, Outcome: OutcomeOK, Ops: []Op{rd(1, 1, 2)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.HasAnomaly(AnomalyG1b) {
			t.Fatalf("expected G1b anomaly, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("G1c_circular_information_flow", func(t *testing.T) {
		// T1 appends k1=1, reads k2=[2] (written by T2): T2 -wr(k2)-> T1.
		// T2 appends k2=2, reads k1=[1] (written by T1): T1 -wr(k1)-> T2.
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{app(1, 1), rd(2, 2)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{app(2, 2), rd(1, 1)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.HasAnomaly(AnomalyG1c) {
			t.Fatalf("expected G1c anomaly, got:\n%s", res.FormatAnomalies())
		}
		w := res.AnomaliesMatching(AnomalyG1c)[0]
		if len(w.Cycle) != 2 {
			t.Fatalf("expected minimal 2-txn G1c cycle, got %v", w)
		}
	})

	t.Run("G_single_read_skew", func(t *testing.T) {
		// T1 reads k1=[] (misses T2's append of 1 -> T1 -rw(k1)-> T2),
		// T2 appends k1=1 and k2=2, then T1 reads k2=[2] (T2 -wr(k2)-> T1).
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{rd(1), rd(2, 2)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{app(1, 1), app(2, 2)}},
		}
		res := CheckListAppend(txns, map[int][]int{1: {1}, 2: {2}})
		if !res.HasAnomaly(AnomalyGSingle) {
			t.Fatalf("expected G-single anomaly, got:\n%s", res.FormatAnomalies())
		}
		w := res.AnomaliesMatching(AnomalyGSingle)[0]
		if len(w.Cycle) != 2 {
			t.Fatalf("expected minimal 2-txn G-single cycle, got %v", w)
		}
	})

	t.Run("G2_item_write_skew_not_G_SIa", func(t *testing.T) {
		// T1 reads k2=[], appends k1=1. T2 reads k1=[], appends k2=2.
		// Cycle: T1 -rw(k2)-> T2 -rw(k1)-> T1.
		// Concurrent 2-txn write skew is G2-item (allowed under SI / REPEATABLE READ),
		// NOT G-SIa interference (which requires EndNS < StartNS on an rw edge).
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{rd(2), app(1, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{rd(1), app(2, 2)}},
		}
		res := CheckListAppend(txns, map[int][]int{1: {1}, 2: {2}})
		if res.HasAnomaly(AnomalyGSIa) {
			t.Fatalf("concurrent 2-txn write skew must not be labeled G-SIa, got:\n%s", res.FormatAnomalies())
		}
		if !res.HasAnomaly(AnomalyG2Item) {
			t.Fatalf("expected G2-item anomaly, got:\n%s", res.FormatAnomalies())
		}
		w := res.AnomaliesMatching(AnomalyG2Item)[0]
		if len(w.Cycle) != 2 {
			t.Fatalf("expected minimal 2-txn G2-item cycle, got %v", w)
		}
	})

	t.Run("G_SIa_interference_via_timestamps", func(t *testing.T) {
		// T2 commits strictly before T1 begins (EndNS=100 < StartNS=200),
		// yet T1 reads empty k1 (T1 -rw-> T2) and reads T2's k2=[2] (T2 -wr-> T1).
		txns := []Txn{
			{ID: 2, Outcome: OutcomeOK, StartNS: 50, EndNS: 100, Ops: []Op{app(1, 1), app(2, 2)}},
			{ID: 1, Outcome: OutcomeOK, StartNS: 200, EndNS: 300, Ops: []Op{rd(1), rd(2, 2)}},
		}
		res := CheckListAppend(txns, map[int][]int{1: {1}, 2: {2}})
		if !res.HasAnomaly(AnomalyGSIa) {
			t.Fatalf("expected G-SIa interference anomaly, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("G_SIb_read_only_anomaly", func(t *testing.T) {
		// Fekete's read-only anomaly:
		// T1 reads k2=[] and appends k1=1.
		// T2 reads k1=[], k2=[] and appends k2=2.
		// T3 (read-only) reads k1=[] and k2=[2].
		// Cycle: T1 -rw(k2)-> T2 -wr(k2)-> T3 -rw(k1)-> T1.
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{rd(2), app(1, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{rd(1), rd(2), app(2, 2)}},
			{ID: 3, Outcome: OutcomeOK, Ops: []Op{rd(1), rd(2, 2)}},
		}
		res := CheckListAppend(txns, map[int][]int{1: {1}, 2: {2}})
		if !res.HasAnomaly(AnomalyGSIb) {
			t.Fatalf("expected G-SIb anomaly, got:\n%s", res.FormatAnomalies())
		}
		if !res.HasAnomaly(AnomalyG2Item) {
			t.Fatalf("expected G2-item anomaly, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("forked_lost_append", func(t *testing.T) {
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{app(1, 1)}},
			{ID: 2, Outcome: OutcomeOK, Ops: []Op{app(1, 2)}},
			{ID: 3, Outcome: OutcomeOK, Ops: []Op{rd(1, 1)}},
			{ID: 4, Outcome: OutcomeOK, Ops: []Op{rd(1, 2)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.HasAnomaly(AnomalyLostAppend) {
			t.Fatalf("expected lost-append anomaly, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("internal_read_mismatch", func(t *testing.T) {
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{app(1, 7), rd(1)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.HasAnomaly(AnomalyInternalRead) {
			t.Fatalf("expected internal-read anomaly, got:\n%s", res.FormatAnomalies())
		}
	})

	t.Run("unexplained_append", func(t *testing.T) {
		txns := []Txn{
			{ID: 1, Outcome: OutcomeOK, Ops: []Op{rd(1, 999)}},
		}
		res := CheckListAppend(txns, nil)
		if !res.HasAnomaly(AnomalyUnexplainedAppend) {
			t.Fatalf("expected unexplained-append anomaly, got:\n%s", res.FormatAnomalies())
		}
	})
}

func TestCheckListAppendMinimalCycleExtraction(t *testing.T) {
	// Construct a graph containing both a 4-txn ww cycle (10->11->12->13->10)
	// and a shorter 2-txn ww cycle (10->11->10). The checker must report length 2.
	txns := []Txn{
		{ID: 10, Outcome: OutcomeOK, Ops: []Op{app(1, 1), app(2, 10), app(3, 100)}},
		{ID: 11, Outcome: OutcomeOK, Ops: []Op{app(1, 2), app(3, 101)}},
		{ID: 12, Outcome: OutcomeOK, Ops: []Op{app(2, 11), app(4, 1000)}},
		{ID: 13, Outcome: OutcomeOK, Ops: []Op{app(4, 1001), app(5, 10000)}},
		{ID: 14, Outcome: OutcomeOK, Ops: []Op{
			rd(1, 1, 2),       // 10 -ww-> 11
			rd(3, 101, 100),   // 11 -ww-> 10 (2-cycle!)
			rd(2, 10, 11),     // 10 -ww-> 12
			rd(4, 1000, 1001), // 12 -ww-> 13
			rd(5, 10000),
		}},
	}
	res := CheckListAppend(txns, nil)
	if !res.HasAnomaly(AnomalyG0) {
		t.Fatalf("expected G0, got:\n%s", res.FormatAnomalies())
	}
	w := res.AnomaliesMatching(AnomalyG0)[0]
	if len(w.Cycle) != 2 {
		t.Fatalf("expected minimal 2-txn G0 witness, got len=%d: %s", len(w.Cycle), w.String())
	}
	if !strings.Contains(w.String(), "ww") {
		t.Fatalf("witness string missing edge kind: %s", w.String())
	}
}

func TestCheckRWRegisterHistcheckIntegration(t *testing.T) {
	t.Run("serializable_ok", func(t *testing.T) {
		txns := []RWRegisterTxn{
			{
				ID: 1, Outcome: histcheck.OK, TS: MakeHLCTimestamp(10, 0),
				Writes: []histcheck.Mutation{{Key: "x", Value: "v1"}},
			},
			{
				ID: 2, Outcome: histcheck.OK, TS: MakeHLCTimestamp(20, 0),
				Reads:  []histcheck.Observation{{Key: "x", Value: "v1"}},
				Writes: []histcheck.Mutation{{Key: "y", Value: "v2"}},
			},
		}
		res, err := CheckRWRegisterSerializable(txns)
		if err != nil {
			t.Fatalf("CheckRWRegisterSerializable: %v", err)
		}
		if len(res.Violations) != 0 {
			t.Fatalf("expected no violations, got %v", res.Violations)
		}
	})

	t.Run("write_skew_detected", func(t *testing.T) {
		txns := []RWRegisterTxn{
			{
				ID: 1, Outcome: histcheck.OK, TS: MakeHLCTimestamp(10, 0),
				Reads:  []histcheck.Observation{{Key: "y", Absent: true}},
				Writes: []histcheck.Mutation{{Key: "x", Value: "x1"}},
			},
			{
				ID: 2, Outcome: histcheck.OK, TS: MakeHLCTimestamp(20, 0),
				Reads:  []histcheck.Observation{{Key: "x", Absent: true}},
				Writes: []histcheck.Mutation{{Key: "y", Value: "y2"}},
			},
		}
		res, err := CheckRWRegisterSerializable(txns)
		if err != nil {
			t.Fatalf("CheckRWRegisterSerializable: %v", err)
		}
		if !res.Has(histcheck.NonSerializable) {
			t.Fatalf("expected NonSerializable violation, got %+v", res)
		}
	})
}
