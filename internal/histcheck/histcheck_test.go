package histcheck

import (
	"bytes"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func ts(wall int64) hlc.Timestamp { return hlc.Timestamp{WallTime: wall} }

func put(key, value string) Mutation { return Mutation{Key: key, Value: value} }

func del(key string) Mutation { return Mutation{Key: key, Delete: true} }

func saw(key, value string) Observation { return Observation{Key: key, Value: value} }

func none(key string) Observation { return Observation{Key: key, Absent: true} }

func write(id uint64, invoke, complete int64, outcome Outcome, commit int64, ms ...Mutation) Op {
	op := Op{ID: id, Kind: KindWrite, Invoke: invoke, Complete: complete, Outcome: outcome, Writes: ms}
	if commit != 0 {
		op.TS, op.HasTS = ts(commit), true
	}
	return op
}

func snap(id uint64, invoke, complete int64, at int64, obs ...Observation) Op {
	op := Op{ID: id, Kind: KindSnapshotRead, Invoke: invoke, Complete: complete, Outcome: OK, Reads: obs}
	if at != 0 {
		op.TS, op.HasTS = ts(at), true
	}
	return op
}

func leader(id uint64, invoke, complete int64, o Observation) Op {
	return Op{ID: id, Kind: KindLeaderRead, Invoke: invoke, Complete: complete, Outcome: OK, Reads: []Observation{o}}
}

func session(name string, op Op) Op { op.Session = name; return op }

func run(t *testing.T, ops ...Op) Result {
	t.Helper()
	r, err := CheckHistory(&History{Ops: ops}, Options{MaxSkew: 5})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func expectOnly(t *testing.T, r Result, check Check, ids ...uint64) {
	t.Helper()
	if len(r.Inconclusive) != 0 {
		t.Fatalf("inconclusive: %+v", r.Inconclusive)
	}
	found := false
	for _, v := range r.Violations {
		if v.Check != check {
			t.Fatalf("unexpected violation %v", v)
		}
		if ids != nil && !sameIDs(v.Ops, ids) {
			t.Fatalf("%s witness %v, want %v", check, v.Ops, ids)
		}
		found = true
	}
	if !found {
		t.Fatalf("no %s violation", check)
	}
}

func sameIDs(got, want []uint64) bool {
	if len(got) != len(want) {
		return false
	}
	set := make(map[uint64]bool, len(got))
	for _, id := range got {
		set[id] = true
	}
	for _, id := range want {
		if !set[id] {
			return false
		}
	}
	return true
}

func expectClean(t *testing.T, r Result) {
	t.Helper()
	if len(r.Violations) != 0 || len(r.Inconclusive) != 0 {
		t.Fatalf("violations=%v inconclusive=%+v", r.Violations, r.Inconclusive)
	}
}

func TestUnexplainedReadIsReported(t *testing.T) {
	expectOnly(t, run(t,
		write(1, 0, 10, Fail, 0, put("a", "1")),
		snap(2, 20, 30, 0, saw("a", "1")),
	), UnexplainedRead, 1, 2)
	expectOnly(t, run(t, snap(2, 20, 30, 0, saw("a", "ghost"))), UnexplainedRead, 2)
}

func TestFracturedReadWithoutTimestamps(t *testing.T) {
	// The real-history shape: per-group cuts with no T and no commit ts.
	expectOnly(t, run(t,
		write(1, 0, 10, OK, 0, put("a", "1"), put("b", "1")),
		snap(2, 20, 30, 0, saw("a", "1"), none("b")),
	), FracturedRead, 1, 2)
	// A newer version on the other key is not fractured.
	expectClean(t, run(t,
		write(1, 0, 10, OK, 0, put("a", "1"), put("b", "1")),
		write(2, 20, 30, OK, 0, put("b", "2")),
		snap(3, 40, 50, 0, saw("a", "1"), saw("b", "2")),
	))
	// Absence explained by a delete not known to precede the transaction.
	expectClean(t, run(t,
		write(1, 0, 10, OK, 0, put("a", "1"), put("b", "1")),
		write(2, 5, 30, OK, 0, del("b")),
		snap(3, 40, 50, 0, saw("a", "1"), none("b")),
	))
	// Seen-old version known older by real time.
	expectOnly(t, run(t,
		write(1, 0, 10, OK, 0, put("b", "0")),
		write(2, 20, 30, OK, 0, put("a", "1"), put("b", "1")),
		snap(3, 40, 50, 0, saw("a", "1"), saw("b", "0")),
	), FracturedRead, 1, 2, 3)
}

func TestSnapshotConsistencyFixedTimestamps(t *testing.T) {
	base := []Op{
		write(1, 0, 10, OK, 5, put("a", "1")),
		write(2, 20, 30, OK, 25, put("a", "2")),
	}
	expectClean(t, run(t, append(base,
		snap(3, 40, 50, 24, saw("a", "1")),
		snap(4, 40, 50, 25, saw("a", "2")),
		snap(5, 40, 50, 4, none("a")))...))
	// Fresher than T: the shape of a read that should have refused.
	expectOnly(t, run(t, append(base, snap(3, 40, 50, 24, saw("a", "2")))...), SnapshotInconsistent, 1, 2, 3)
	expectOnly(t, run(t, append(base, snap(3, 40, 50, 4, saw("a", "1")))...), SnapshotInconsistent, 1, 3)
	// Refusal is not a violation.
	refused := snap(3, 40, 50, 0, none("a"))
	refused.Outcome = Refused
	expectClean(t, run(t, append(base, refused)...))
}

func TestSnapshotConsistencyUnknownOutcomeNeedsOneResolution(t *testing.T) {
	unknown := write(2, 20, Never, Unknown, 0, put("a", "2"))
	// One read sees the unknown write at 30; another at 40 does not. The
	// write cannot be both committed at <= 30 and not visible at 40.
	expectOnly(t, run(t,
		write(1, 0, 10, OK, 5, put("a", "1")),
		unknown,
		snap(3, 50, 60, 30, saw("a", "2")),
		snap(4, 50, 60, 40, saw("a", "1")),
	), SnapshotInconsistent, 1, 2, 3, 4)
	// Visible at 40 but not at 30 is explained by a commit ts in (30, 40].
	expectClean(t, run(t,
		write(1, 0, 10, OK, 5, put("a", "1")),
		unknown,
		snap(3, 50, 60, 30, saw("a", "1")),
		snap(4, 50, 60, 40, saw("a", "2")),
	))
	// Two unknown writes ordered by two reads, then contradicted by a third.
	u3 := write(3, 20, Never, Unknown, 0, put("a", "3"))
	expectClean(t, run(t, unknown, u3,
		snap(4, 50, 60, 30, saw("a", "2")),
		snap(5, 50, 60, 40, saw("a", "3")),
	))
	expectOnly(t, run(t, unknown, u3,
		snap(4, 50, 60, 30, saw("a", "2")),
		snap(5, 50, 60, 40, saw("a", "3")),
		snap(6, 50, 60, 35, saw("a", "2")),
		snap(7, 50, 60, 33, saw("a", "3")),
	), SnapshotInconsistent)
	// Atomicity: one unknown transaction has one commit ts across keys.
	tx := write(1, 0, Never, Unknown, 0, put("a", "1"), put("b", "1"))
	expectClean(t, run(t, tx, snap(2, 50, 60, 30, saw("a", "1"), saw("b", "1"))))
	r := run(t, tx,
		snap(2, 50, 60, 30, saw("a", "1")),
		snap(3, 50, 60, 40, none("b")),
	)
	expectOnly(t, r, SnapshotInconsistent, 1, 2, 3)
}

func TestSnapshotConsistencyAbsenceIsAmbiguous(t *testing.T) {
	expectClean(t, run(t,
		write(1, 0, 10, OK, 5, put("a", "1")),
		write(2, 0, Never, Unknown, 0, del("a")),
		snap(3, 50, 60, 30, none("a")),
		snap(4, 50, 60, 6, saw("a", "1")),
	))
	expectOnly(t, run(t,
		write(1, 0, 10, OK, 5, put("a", "1")),
		write(2, 0, Never, Unknown, 0, del("a")),
		snap(3, 50, 60, 30, none("a")),
		snap(4, 50, 60, 40, saw("a", "1")),
	), SnapshotInconsistent, 1, 2, 3, 4)
}

func TestSnapshotConsistencyAbsenceWithUnknownWritersSearches(t *testing.T) {
	// Absence at 30 is explained by the unknown delete committing after the
	// unknown put and both at or below 30, or by neither having committed.
	put2 := write(2, 0, Never, Unknown, 0, put("a", "2"))
	del3 := write(3, 0, Never, Unknown, 0, del("a"))
	expectClean(t, run(t, put2, del3,
		snap(4, 50, 60, 20, saw("a", "2")),
		snap(5, 50, 60, 30, none("a")),
	))
	// Seeing the put at 40 rules out both: the delete would have to be at
	// or below 30 and below the put, which is at or below 20.
	expectOnly(t, run(t, put2, del3,
		snap(4, 50, 60, 20, saw("a", "2")),
		snap(5, 50, 60, 30, none("a")),
		snap(6, 50, 60, 40, saw("a", "2")),
	), SnapshotInconsistent, 2, 3, 4, 5, 6)
}

func on(gateway string, groups []string, op Op) Op {
	op.Gateway, op.Groups = gateway, groups
	return op
}

func TestTimestampRealTimeOrder(t *testing.T) {
	// MaxSkew is 5 in run: disjoint pairs may reverse by up to 10.
	earlier := on("gw1", []string{"g1"}, write(1, 0, 10, OK, 50, put("a", "1")))
	// Disjoint groups and gateways, reversed by 10: an observation.
	r := run(t, earlier, on("gw2", []string{"g2"}, write(2, 20, 30, OK, 40, put("b", "1"))))
	expectClean(t, r)
	if r.Count(CausalReverse) != 1 || r.Notes[0].Exposed != 0 {
		t.Fatalf("notes %+v", r.Notes)
	}
	// Reversed by 11: beyond any two clocks' skew.
	expectOnly(t, run(t, earlier, on("gw2", []string{"g2"}, write(2, 20, 30, OK, 39, put("b", "1")))),
		TimestampRealTimeOrder, 1, 2)
	// Sharing a group, a gateway, a session or a key makes the order exact.
	for name, later := range map[string]Op{
		"group":   on("gw2", []string{"g1"}, write(2, 20, 30, OK, 49, put("b", "1"))),
		"gateway": on("gw1", []string{"g2"}, write(2, 20, 30, OK, 49, put("b", "1"))),
		"key":     on("gw2", []string{"g2"}, write(2, 20, 30, OK, 49, put("a", "2"))),
	} {
		t.Run(name, func(t *testing.T) { expectOnly(t, run(t, earlier, later), TimestampRealTimeOrder, 1, 2) })
	}
	expectOnly(t, run(t, session("s", earlier), session("s", on("gw2", []string{"g2"},
		write(2, 20, 30, OK, 49, put("b", "1"))))), TimestampRealTimeOrder, 1, 2)
	// Concurrent writes may take any order.
	expectClean(t, run(t,
		on("gw1", []string{"g1"}, write(1, 0, 30, OK, 50, put("a", "1"))),
		on("gw1", []string{"g1"}, write(2, 20, 40, OK, 40, put("b", "1"))),
	))
}

// TestStrictRealTimeMakesEveryReversalAViolation: under StrictRealTime a
// disjoint-scope reversal within the skew bound is a violation, not a note.
func TestStrictRealTimeMakesEveryReversalAViolation(t *testing.T) {
	h := &History{Ops: []Op{
		on("gw1", []string{"g1"}, write(1, 0, 10, OK, 50, put("a", "1"))),
		on("gw2", []string{"g2"}, write(2, 20, 30, OK, 49, put("b", "1"))),
	}}
	r, err := CheckHistory(h, Options{MaxSkew: 5, StrictRealTime: true})
	if err != nil {
		t.Fatal(err)
	}
	expectOnly(t, r, TimestampRealTimeOrder, 1, 2)
	if len(r.Notes) != 0 {
		t.Fatalf("notes %+v", r.Notes)
	}
}

// TestCausalReverseIsExposedByAnAsOfRead is the anomaly in its smallest
// form: write 1 completes before write 2 is invoked, on disjoint groups
// through different gateways whose clocks differ, so ts(2) < ts(1). A read
// at T between them sees write 2 and not write 1. Every check passes; the
// checker names the reversal and the read that exposes it.
func TestCausalReverseIsExposedByAnAsOfRead(t *testing.T) {
	r := run(t,
		on("gw-fast", []string{"g1"}, write(1, 0, 10, OK, 58, put("a", "1"))),
		on("gw-slow", []string{"g2"}, write(2, 20, 30, OK, 52, put("b", "1"))),
		snap(3, 40, 50, 55, none("a"), saw("b", "1")),
	)
	expectClean(t, r)
	if r.Count(CausalReverse) != 1 || r.Notes[0].Exposed != 3 {
		t.Fatalf("notes %+v", r.Notes)
	}
}

func TestStrongReadsAreLinearizablePerKey(t *testing.T) {
	strong := func(id uint64, invoke, complete, at int64, obs ...Observation) Op {
		op := snap(id, invoke, complete, at, obs...)
		op.Kind = KindStrongRead
		return op
	}
	// A strong read invoked after a write completed must see it, even when
	// its T is consistent with not seeing it.
	expectOnly(t, run(t,
		write(1, 0, 10, OK, 50, put("a", "1")),
		strong(2, 20, 30, 40, none("a"), none("b")),
	), Nonlinearizable, 1, 2)
	// The same observation from an as-of read is fine.
	expectClean(t, run(t,
		write(1, 0, 10, OK, 50, put("a", "1")),
		snap(2, 20, 30, 40, none("a"), none("b")),
	))
	expectClean(t, run(t,
		write(1, 0, 10, OK, 50, put("a", "1")),
		strong(2, 20, 30, 50, saw("a", "1"), none("b")),
	))
}

func TestLinearizability(t *testing.T) {
	expectClean(t, run(t,
		write(1, 0, 10, OK, 0, put("a", "1")),
		write(2, 5, 30, OK, 0, put("a", "2")),
		leader(3, 12, 14, saw("a", "2")),
		leader(4, 16, 18, saw("a", "2")),
		leader(5, 0, 4, none("a")),
	))
	// A stale read after a newer read returned.
	expectOnly(t, run(t,
		write(1, 0, 10, OK, 0, put("a", "1")),
		write(2, 5, 30, OK, 0, put("a", "2")),
		leader(3, 12, 14, saw("a", "2")),
		leader(4, 16, 18, saw("a", "1")),
	), Nonlinearizable, 1, 2, 3, 4)
	// An unknown-outcome write may take effect late, or never.
	expectClean(t, run(t,
		write(1, 0, Never, Unknown, 0, put("a", "1")),
		leader(2, 10, 20, none("a")),
		leader(3, 30, 40, saw("a", "1")),
	))
	expectOnly(t, run(t,
		write(1, 0, Never, Unknown, 0, put("a", "1")),
		leader(2, 10, 20, saw("a", "1")),
		leader(3, 30, 40, none("a")),
	), Nonlinearizable, 1, 2, 3)
}

func TestSessionGuarantees(t *testing.T) {
	expectOnly(t, run(t,
		session("s", snap(1, 0, 10, 20, none("a"))),
		session("s", snap(2, 20, 30, 15, none("a"))),
	), SessionTimestampRegression, 1, 2)
	expectOnly(t, run(t,
		session("s", write(1, 0, 10, OK, 9, put("a", "1"))),
		session("s", snap(2, 20, 30, 8, none("a"))),
	), ReadYourWrites, 1, 2)
	expectClean(t, run(t,
		session("s", write(1, 0, 10, OK, 9, put("a", "1"))),
		session("s", snap(2, 20, 30, 9, saw("a", "1"))),
		session("s", snap(3, 40, 50, 9, saw("a", "1"))),
	))
}

func TestStalenessBound(t *testing.T) {
	stale := func(at int64) Op {
		return Op{ID: 1, Kind: KindStaleRead, Invoke: 100, Complete: 110, Outcome: OK,
			TS: ts(at), HasTS: true, Staleness: 20, Reads: []Observation{none("a")}}
	}
	expectClean(t, run(t, stale(75))) // 100 - 20 - 5
	expectOnly(t, run(t, stale(74)), StalenessBound, 1)
}

func TestJSONLinesRoundTripIsStableAndStrict(t *testing.T) {
	h := &History{Ops: []Op{
		session("c1", write(7, 10, 20, OK, 15, put("a", "v7"), del("b"))),
		{ID: 8, Kind: KindSnapshotRead, Invoke: 30, Complete: 40, Outcome: OK,
			TS: hlc.Timestamp{WallTime: 25, Logical: 3}, HasTS: true,
			Reads: []Observation{saw("a", "v7"), none("b")}},
		{ID: 9, Kind: KindStaleRead, Invoke: 50, Complete: 60, Outcome: Refused, Staleness: 1000000,
			Reads: []Observation{none("a")}},
		write(10, 70, Never, Unknown, 0, put("a", "v10")),
		on("gw1", []string{"g1", "g2"}, write(11, 80, 90, OK, 85, put("a", "v11"), put("c", "v11"))),
		{ID: 12, Kind: KindStrongRead, Invoke: 100, Complete: 110, Outcome: OK, Gateway: "gw2",
			TS: ts(95), HasTS: true, Reads: []Observation{saw("a", "v11")}},
	}}
	var buf bytes.Buffer
	if err := WriteJSONLines(&buf, h); err != nil {
		t.Fatal(err)
	}
	golden := `{"id":7,"session":"c1","kind":"write","invoke_ns":10,"complete_ns":20,"outcome":"ok","ts":{"wall_ns":15,"logical":0},"writes":[{"key":"a","value":"v7"},{"key":"b","delete":true}]}
{"id":8,"kind":"snapshot_read","invoke_ns":30,"complete_ns":40,"outcome":"ok","ts":{"wall_ns":25,"logical":3},"reads":[{"key":"a","value":"v7"},{"key":"b","absent":true}]}
{"id":9,"kind":"stale_read","invoke_ns":50,"complete_ns":60,"outcome":"refused","reads":[{"key":"a","absent":true}],"staleness_ns":1000000}
{"id":10,"kind":"write","invoke_ns":70,"outcome":"unknown","writes":[{"key":"a","value":"v10"}]}
{"id":11,"kind":"write","invoke_ns":80,"complete_ns":90,"outcome":"ok","ts":{"wall_ns":85,"logical":0},"writes":[{"key":"a","value":"v11"},{"key":"c","value":"v11"}],"gateway":"gw1","groups":["g1","g2"]}
{"id":12,"kind":"strong_read","invoke_ns":100,"complete_ns":110,"outcome":"ok","ts":{"wall_ns":95,"logical":0},"reads":[{"key":"a","value":"v11"}],"gateway":"gw2"}
`
	if buf.String() != golden {
		t.Fatalf("encoding drifted:\n%s", buf.String())
	}
	back, err := ReadJSONLines(strings.NewReader(golden))
	if err != nil {
		t.Fatal(err)
	}
	var again bytes.Buffer
	if err := WriteJSONLines(&again, back); err != nil || again.String() != golden {
		t.Fatalf("round trip: %v\n%s", err, again.String())
	}
	for _, bad := range []string{
		`{"id":1,"kind":"write","invoke_ns":0,"complete_ns":1,"outcome":"ok","writes":[{"key":"a","value":"x"}],"extra":1}`,
		`{"id":1,"kind":"write","invoke_ns":0,"outcome":"ok","writes":[{"key":"a","value":"x"}]}`,
		`{"id":1,"kind":"read","invoke_ns":0,"complete_ns":1,"outcome":"ok"}`,
		`{"id":1,"kind":"write","invoke_ns":0,"complete_ns":1,"outcome":"ok","writes":[{"key":"a","value":"x"}]}
{"id":2,"kind":"write","invoke_ns":0,"complete_ns":1,"outcome":"ok","writes":[{"key":"a","value":"x"}]}`,
	} {
		if _, err := ReadJSONLines(strings.NewReader(bad)); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
