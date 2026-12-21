package replicatedstate

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

type rangeCheckFixture struct {
	relationBundleFixture
	rows   map[string][]byte
	index  uint64
	seq    uint64
	issued map[distributedtxn.ID]uint64
}

func newRangeCheckFixture(t *testing.T) *rangeCheckFixture {
	t.Helper()
	f := &rangeCheckFixture{relationBundleFixture: newRelationBundleFixture(t, true), rows: map[string][]byte{}, index: 3, seq: 1, issued: map[distributedtxn.ID]uint64{}}
	for _, k := range []string{"rc-1", "rc-3", "rc-5", "rz-0"} {
		f.put(t, k, `{"email":"`+k+`@example.com"}`)
	}
	return f
}

func (f *rangeCheckFixture) next() uint64 { f.index++; return f.index - 1 }

func (f *rangeCheckFixture) put(t *testing.T, key, doc string) {
	t.Helper()
	f.rows[key] = seedRelationDocument(t, f.relationBundleFixture, f.next(), f.seq, []byte(key), doc)
	f.seq++
}

// expect builds a check of (after, through] from the fixture's rows, as a
// transaction that listed and read exactly them would.
func (f *rangeCheckFixture) expect(owner distributedtxn.ID, after, through string, skipValues ...string) distributedtxn.RangeCheck {
	c := distributedtxn.RangeCheck{Relation: 1, Owner: owner, After: []byte(after), Through: []byte(through)}
	if after == "" {
		c.After = nil
	}
	if through == "" {
		c.Through = nil
	}
	skip := map[string]bool{}
	for _, k := range skipValues {
		skip[k] = true
	}
	for k, v := range f.rows {
		if !c.Contains([]byte(k)) {
			continue
		}
		if !skip[k] {
			c.Rows.AddRow([]byte(k), uint64(len(v)), sha256.Sum256(v))
		}
	}
	return c
}

// apply proposes one single-target apply with checks and batches and
// returns its result code.
func (f *rangeCheckFixture) apply(t *testing.T, id distributedtxn.ID, checks []distributedtxn.RangeCheck, batches []replication.RelationMutationBatch) uint32 {
	t.Helper()
	f.issued[id]++
	sequence := f.issued[id]
	var control distributedtxn.ReplicatedCommand
	if len(batches) == 0 {
		// A check-only command: no relation batch, the empty digest.
		control = fusedTargetControl(t, f.relationBundleFixture, id, distributedtxn.ReplicatedApplySingleTarget, sequence,
			intentConflictPutBatches([]byte("unused"), `{}`))
		control.Target.MutationDigest = replication.TransactionEmptyMutationDigest()
		control.Target.IntentScopes, control.Target.BucketBits = nil, 0
	} else {
		control = fusedTargetControl(t, f.relationBundleFixture, id, distributedtxn.ReplicatedApplySingleTarget, sequence, batches)
	}
	payload, err := distributedtxn.AppendRangeChecks(nil, checks)
	if err != nil {
		t.Fatal(err)
	}
	control.Payload = payload
	code, _, err := applyTransactionCommandCode(t, f.machine, f.next(), transactionCompletionCommand(t, f.binding, control, batches))
	if err != nil {
		t.Fatal(err)
	}
	return code
}

func TestRangeCheckDecidesListedKeysValuesAndIntents(t *testing.T) {
	owner := transactionCodecID(230)
	t.Run("unchanged range applies", func(t *testing.T) {
		f := newRangeCheckFixture(t)
		for _, bounds := range [][2]string{{"rc-0", "rc-9"}, {"", ""}, {"rc-1", "rc-5"}, {"rc-3", ""}, {"", "rc-3"}} {
			if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, bounds[0], bounds[1])}, nil); code != ResultApplied {
				t.Fatalf("range %q: code %d, want applied", bounds, code)
			}
		}
	})
	t.Run("insert into range conflicts", func(t *testing.T) {
		f := newRangeCheckFixture(t)
		check := f.expect(owner, "rc-0", "rc-9")
		f.put(t, "rc-4", `{"email":"phantom@example.com"}`)
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{check}, nil); code != ResultIndexConflict {
			t.Fatalf("phantom insert: code %d, want conflict", code)
		}
	})
	t.Run("insert outside range applies", func(t *testing.T) {
		f := newRangeCheckFixture(t)
		check := f.expect(owner, "rc-1", "rc-5")
		f.put(t, "rc-6", `{"email":"outside@example.com"}`)
		f.put(t, "rc-0", `{"email":"below@example.com"}`)
		f.put(t, "rc-1x", `{"email":"inside@example.com"}`)
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{check}, nil); code != ResultIndexConflict {
			t.Fatalf("insert inside: code %d, want conflict", code)
		}
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, "rc-1x", "rc-5")}, nil); code != ResultApplied {
			t.Fatalf("unchanged subrange: code %d, want applied", code)
		}
	})
	t.Run("update or delete in range conflicts", func(t *testing.T) {
		f := newRangeCheckFixture(t)
		check := f.expect(owner, "", "")
		f.put(t, "rc-3", `{"email":"changed@example.com"}`)
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{check}, nil); code != ResultIndexConflict {
			t.Fatalf("update: code %d, want conflict", code)
		}
		check = f.expect(owner, "", "")
		del := f.command(t, f.seq, replication.RelationMutationBatch{Relation: 1,
			Mutations: []replication.Mutation{{Kind: replication.MutationDelete, Key: []byte("rc-5")}}})
		f.seq++
		if _, err := f.machine.ApplyNormal(normalMeta(f.next()), del); err != nil {
			t.Fatal(err)
		}
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{check}, nil); code != ResultIndexConflict {
			t.Fatalf("delete: code %d, want conflict", code)
		}
	})
	t.Run("pending foreign insert conflicts and own intents are exempt", func(t *testing.T) {
		f := newRangeCheckFixture(t)
		pending := transactionCodecID(231)
		// A staged, undecided insert of a key that is not a row yet.
		applyTransactionCommand(t, f.machine, f.next(), fusedPrepareCommand(t, f.relationBundleFixture, pending,
			intentConflictPutBatches([]byte("rc-4"), `{"email":"pending@example.com"}`)))
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, "rc-0", "rc-9")}, nil); code != ResultIntentBusy {
			t.Fatalf("pending foreign insert: code %d, want intent busy", code)
		}
		if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, "rc-4", "rc-9")}, nil); code != ResultApplied {
			t.Fatalf("range past the intent: code %d, want applied", code)
		}
		// The pending transaction's own validation exempts its intent.
		if code := f.apply(t, transactionCodecID(232), []distributedtxn.RangeCheck{f.expect(pending, "rc-0", "rc-9")}, nil); code != ResultApplied {
			t.Fatalf("own intent: code %d, want applied", code)
		}
		// A staged update of an existing row: Owner's value is exempt.
		other := transactionCodecID(233)
		applyTransactionCommand(t, f.machine, f.next(), fusedPrepareCommand(t, f.relationBundleFixture, other,
			intentConflictPutBatches([]byte("rz-0"), `{"email":"rz-updated@example.com"}`)))
		if code := f.apply(t, transactionCodecID(234), []distributedtxn.RangeCheck{f.expect(other, "rc-9", "", "rz-0")}, nil); code != ResultApplied {
			t.Fatalf("own staged update: code %d, want applied", code)
		}
		if code := f.apply(t, transactionCodecID(235), []distributedtxn.RangeCheck{f.expect(owner, "rc-9", "")}, nil); code != ResultIntentBusy {
			t.Fatalf("foreign staged update: code %d, want intent busy", code)
		}
	})
	t.Run("one-phase writes in range are exempt and applied", func(t *testing.T) {
		f := newRangeCheckFixture(t)
		id := transactionCodecID(236)
		check := f.expect(id, "rc-0", "rc-9", "rc-3")
		batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{
			{Kind: replication.MutationPut, Key: []byte("rc-3"), Value: []byte(`{"email":"rc-3-new@example.com"}`)},
			{Kind: replication.MutationPut, Key: []byte("rc-7"), Value: []byte(`{"email":"rc-7@example.com"}`)},
		}}}
		if code := f.apply(t, id, []distributedtxn.RangeCheck{check}, batches); code != ResultApplied {
			t.Fatalf("one-phase: code %d, want applied", code)
		}
		if _, found, err := f.base.Table.AppendRaw(nil, []byte("rc-7")); err != nil || !found {
			t.Fatalf("one-phase write not applied: found=%v err=%v", found, err)
		}
		// A failing check applies none of the command's writes.
		stale := f.expect(transactionCodecID(237), "rc-0", "rc-9")
		f.put(t, "rc-2", `{"email":"rc-2@example.com"}`)
		if code := f.apply(t, transactionCodecID(237), []distributedtxn.RangeCheck{stale},
			intentConflictPutBatches([]byte("rc-8"), `{"email":"rc-8@example.com"}`)); code != ResultIndexConflict {
			t.Fatalf("stale one-phase: code %d, want conflict", code)
		}
		if _, found, err := f.base.Table.AppendRaw(nil, []byte("rc-8")); err != nil || found {
			t.Fatalf("refused one-phase write applied: found=%v err=%v", found, err)
		}
	})
}

// TestRangeCheckLongKeysPastTheInlineIntentBound covers keys longer than an
// intent key holds inline: intents then order by a truncated prefix, so the
// check filters intents sharing it by their raw key.
func TestRangeCheckLongKeysPastTheInlineIntentBound(t *testing.T) {
	f := newRangeCheckFixture(t)
	prefix := strings.Repeat("p", transactionIntentInlineKeyBytes+4)
	long := func(suffix string) string { return prefix + suffix }
	for _, k := range []string{"b", "d", "f"} {
		f.put(t, long(k), `{"email":"long-`+k+`@example.com"}`)
	}
	owner := transactionCodecID(240)
	pending := transactionCodecID(241)
	applyTransactionCommand(t, f.machine, f.next(), fusedPrepareCommand(t, f.relationBundleFixture, pending,
		intentConflictPutBatches([]byte(long("e")), `{"email":"pending@example.com"}`)))
	// The pending key shares every ordered byte with the bounds of both
	// ranges, but only one range holds it.
	if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, long("a"), long("d"))}, nil); code != ResultApplied {
		t.Fatalf("range below the long intent: code %d, want applied", code)
	}
	if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, long("d"), long("f"))}, nil); code != ResultIntentBusy {
		t.Fatalf("range holding the long intent: code %d, want intent busy", code)
	}
	if code := f.apply(t, owner, []distributedtxn.RangeCheck{f.expect(owner, long("e"), "")}, nil); code != ResultApplied {
		t.Fatalf("range above the long intent: code %d, want applied", code)
	}
}

func TestRangeChecksCodecRoundTripAndOrderIndependence(t *testing.T) {
	checks := []distributedtxn.RangeCheck{
		{Relation: 1, Owner: transactionCodecID(1), After: []byte("a"), Through: []byte("m")},
		{Relation: 2, Owner: transactionCodecID(2)},
	}
	checks[0].Rows.AddRow([]byte("b"), 1, sha256.Sum256([]byte("1")))
	checks[0].Rows.AddRow([]byte("c"), 1, sha256.Sum256([]byte("2")))
	var reversed distributedtxn.RangeSum
	reversed.AddRow([]byte("c"), 1, sha256.Sum256([]byte("2")))
	reversed.AddRow([]byte("b"), 1, sha256.Sum256([]byte("1")))
	if reversed != checks[0].Rows {
		t.Fatal("range sum depends on order")
	}
	payload, err := distributedtxn.AppendRangeChecks(nil, checks)
	if err != nil {
		t.Fatal(err)
	}
	it, err := distributedtxn.OpenRangeChecks(payload)
	if err != nil || it.Count() != 2 {
		t.Fatalf("open: %v count %d", err, it.Count())
	}
	for i := 0; it.Next(); i++ {
		got := it.Check()
		if got.Relation != checks[i].Relation || string(got.After) != string(checks[i].After) ||
			string(got.Through) != string(checks[i].Through) || got.Rows != checks[i].Rows || got.Owner != checks[i].Owner {
			t.Fatalf("check %d round trip: %+v want %+v", i, got, checks[i])
		}
	}
	for cut := 0; cut < len(payload); cut++ {
		if _, err := distributedtxn.OpenRangeChecks(payload[:cut]); err == nil {
			t.Fatalf("truncated payload at %d opened", cut)
		}
	}
	bad := []distributedtxn.RangeCheck{{Relation: 1, Owner: transactionCodecID(1), After: []byte("m"), Through: []byte("a")}}
	if _, err := distributedtxn.AppendRangeChecks(nil, bad); err == nil {
		t.Fatal("inverted range encoded")
	}
}

// TestRangeChecksOneCommandCarriesManyChecks: one check-only command carries
// 300 checks, far past the former 64 per command; it applies when every
// range is unchanged and conflicts when one of them, the last, is not.
func TestRangeChecksOneCommandCarriesManyChecks(t *testing.T) {
	owner := transactionCodecID(231)
	f := newRangeCheckFixture(t)
	checks := make([]distributedtxn.RangeCheck, 300)
	for i := range checks {
		checks[i] = f.expect(owner, "rc-1", "rc-5")
	}
	if code := f.apply(t, owner, checks, nil); code != ResultApplied {
		t.Fatalf("300 unchanged checks: code %d, want applied", code)
	}
	checks[len(checks)-1] = f.expect(owner, "rc-1", "rc-5", "rc-3")
	if code := f.apply(t, owner, checks, nil); code != ResultIndexConflict {
		t.Fatalf("300 checks with a stale last one: code %d, want index conflict", code)
	}
}
