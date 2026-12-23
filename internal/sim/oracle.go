package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

// TriBool models SQL three-valued logic (FALSE, TRUE, NULL/UNKNOWN).
type TriBool uint8

const (
	TriFalse TriBool = iota
	TriTrue
	TriNull
)

// OptInt is a nullable int64 value for 3VL oracle tests.
type OptInt struct {
	Val   int64
	Valid bool
}

// TriNot implements SQL NOT under Kleene three-valued logic.
func TriNot(a TriBool) TriBool {
	switch a {
	case TriTrue:
		return TriFalse
	case TriFalse:
		return TriTrue
	default:
		return TriNull
	}
}

// TriAnd implements SQL AND under Kleene three-valued logic.
func TriAnd(a, b TriBool) TriBool {
	if a == TriFalse || b == TriFalse {
		return TriFalse
	}
	if a == TriTrue && b == TriTrue {
		return TriTrue
	}
	return TriNull
}

// TriOr implements SQL OR under Kleene three-valued logic.
func TriOr(a, b TriBool) TriBool {
	if a == TriTrue || b == TriTrue {
		return TriTrue
	}
	if a == TriFalse && b == TriFalse {
		return TriFalse
	}
	return TriNull
}

// TriEqInt evaluates SQL (a = b), returning TriNull when either side is NULL.
func TriEqInt(a, b OptInt) TriBool {
	if !a.Valid || !b.Valid {
		return TriNull
	}
	if a.Val == b.Val {
		return TriTrue
	}
	return TriFalse
}

// TriLtInt evaluates SQL (a < b), returning TriNull when either side is NULL.
func TriLtInt(a, b OptInt) TriBool {
	if !a.Valid || !b.Valid {
		return TriNull
	}
	if a.Val < b.Val {
		return TriTrue
	}
	return TriFalse
}

// TLPResult holds the four result multisets for a Ternary Logic Partitioning
// check: All == True ∪ False ∪ Null.
type TLPResult[R comparable] struct {
	All   []R
	True  []R
	False []R
	Null  []R
}

// CheckTLP asserts that the disjoint union of True, False, and Null matches All
// exactly as a multiset (catching lost, duplicated, or misclassified NULL rows).
func CheckTLP[R comparable](res TLPResult[R]) error {
	counts := make(map[R]int, len(res.All))
	for _, r := range res.All {
		counts[r]++
	}
	for _, part := range []struct {
		name string
		rows []R
	}{
		{"TRUE", res.True},
		{"FALSE", res.False},
		{"NULL", res.Null},
	} {
		for _, r := range part.rows {
			c, ok := counts[r]
			if !ok || c == 0 {
				return fmt.Errorf("sim/tlp: extra or duplicate row %v in %s partition", r, part.name)
			}
			if c == 1 {
				delete(counts, r)
			} else {
				counts[r] = c - 1
			}
		}
	}
	if len(counts) != 0 {
		for r, c := range counts {
			return fmt.Errorf("sim/tlp: missing row %v (count=%d) from TRUE/FALSE/NULL union", r, c)
		}
	}
	return nil
}

// CheckTLPInt partitions row indices [0..len(rows)) using pred and compares the
// engine evaluator's output for each TriBool branch via CheckTLP.
func CheckTLPInt(rows []OptInt, pred func(OptInt) TriBool, eval func(TriBool) []int) error {
	all := make([]int, len(rows))
	for i := range rows {
		all[i] = i
	}
	res := TLPResult[int]{
		All:   all,
		True:  eval(TriTrue),
		False: eval(TriFalse),
		Null:  eval(TriNull),
	}
	if err := CheckTLP(res); err != nil {
		return err
	}
	// Verify every row's assigned partition matches the reference predicate.
	want := make(map[int]TriBool, len(rows))
	for i, r := range rows {
		want[i] = pred(r)
	}
	for _, branch := range []struct {
		v    TriBool
		rows []int
	}{
		{TriTrue, res.True},
		{TriFalse, res.False},
		{TriNull, res.Null},
	} {
		for _, idx := range branch.rows {
			if want[idx] != branch.v {
				return fmt.Errorf("sim/tlp: row %d placed in branch %d, want %d", idx, branch.v, want[idx])
			}
		}
	}
	return nil
}

// CheckNoREC compares an optimized query's matching count against an
// unoptimized full-scan reference count.
func CheckNoREC(optimizedCount int, referenceScan func() int) error {
	ref := referenceScan()
	if optimizedCount != ref {
		return fmt.Errorf("sim/norec: optimized count=%d != reference scan count=%d", optimizedCount, ref)
	}
	return nil
}

// ModelChecker tracks a simple reference map[uint64]uint64 state model and
// validates simulated engine state digests and exact key-value dumps.
type ModelChecker struct {
	model map[uint64]uint64
}

// NewModelChecker creates an empty reference model checker.
func NewModelChecker() *ModelChecker {
	return &ModelChecker{model: make(map[uint64]uint64)}
}

// Put records key -> val in the reference model.
func (m *ModelChecker) Put(k, v uint64) {
	m.model[k] = v
}

// Delete removes key from the reference model.
func (m *ModelChecker) Delete(k uint64) {
	delete(m.model, k)
}

// Len returns the number of live keys in the reference model.
func (m *ModelChecker) Len() int {
	return len(m.model)
}

// Digest returns a deterministic SHA-256 over the sorted (key, value) pairs.
func (m *ModelChecker) Digest() [32]byte {
	keys := make([]uint64, 0, len(m.model))
	for k := range m.model {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	h := sha256.New()
	var buf [16]byte
	for _, k := range keys {
		binary.LittleEndian.PutUint64(buf[0:8], k)
		binary.LittleEndian.PutUint64(buf[8:16], m.model[k])
		_, _ = h.Write(buf[:])
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// Verify compares engineDigest against the reference model digest. On mismatch,
// if engineDump is non-nil, it scans the engine state to pinpoint the first
// divergent key.
func (m *ModelChecker) Verify(engineDigest [32]byte, engineDump func(fn func(k, v uint64))) error {
	want := m.Digest()
	if engineDigest == want {
		return nil
	}
	if engineDump == nil {
		return fmt.Errorf("sim/model: digest mismatch got=%x want=%x", engineDigest, want)
	}
	seen := make(map[uint64]uint64, len(m.model))
	var firstErr error
	engineDump(func(k, v uint64) {
		if firstErr != nil {
			return
		}
		seen[k] = v
		wv, ok := m.model[k]
		if !ok {
			firstErr = fmt.Errorf("sim/model: unexpected key=%d val=%d", k, v)
		} else if wv != v {
			firstErr = fmt.Errorf("sim/model: key=%d got=%d want=%d", k, v, wv)
		}
	})
	if firstErr != nil {
		return firstErr
	}
	for k, wv := range m.model {
		if _, ok := seen[k]; !ok {
			return fmt.Errorf("sim/model: missing key=%d want=%d", k, wv)
		}
	}
	return fmt.Errorf("sim/model: digest mismatch got=%x want=%x (entries matched)", engineDigest, want)
}
