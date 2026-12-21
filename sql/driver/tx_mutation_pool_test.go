package driver

import "testing"

func TestMutationPoolBudget(t *testing.T) {
	var pool mutationPool
	for range 64 {
		pool.put(&txMutation{bytes: make([]byte, 1, 2048)})
	}
	if pool.retained != 64<<10 || len(pool.entries) != 32 {
		t.Fatalf("retained %d bytes in %d entries", pool.retained, len(pool.entries))
	}
	m := pool.take()
	m.bytes = make([]byte, 1, 4096)
	pool.put(m)
	if pool.retained != 62<<10 || len(pool.entries) != 31 {
		t.Fatal("oversized replacement retained or capacity charged incorrectly")
	}
	for range 300 {
		pool.put(new(txMutation))
	}
	if len(pool.entries) != 256 {
		t.Fatal("empty rows bypassed entry limit")
	}
}

func TestMutationPoolRepeatedBatch(t *testing.T) {
	var state txTable
	var rows [64]*txMutation
	for i := range rows {
		rows[i] = &txMutation{bytes: make([]byte, 1, i+1)}
		state.writes.insert(string(rune(i+1)), rows[i])
	}
	if got := testing.AllocsPerRun(100, func() {
		state.reusable = state.writes.recycle(state.reusable)
		for _, want := range rows {
			if state.reusable.take() != want {
				t.Fatal("repeated batch lost row buffer")
			}
		}
		if state.reusable.retained != 0 {
			t.Fatal("checked out buffers still charged")
		}
	}); got != 0 {
		t.Fatalf("warm recycle allocated %v times", got)
	}
}
