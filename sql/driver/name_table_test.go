package driver

import "testing"

func testNameTable[V any](entries map[string]V) *nameTable[V] {
	t := newNameTable[V](len(entries))
	for k, v := range entries {
		t.set(k, v)
	}
	return t
}

func testGrants(entries map[string]map[string]uint8) *nameTable[*nameTable[uint8]] {
	t := newNameTable[*nameTable[uint8]](len(entries))
	for k, v := range entries {
		t.set(k, testNameTable(v))
	}
	return t
}

func TestNameTableNilAndReplacement(t *testing.T) {
	var names *nameTable[*viewMeta]
	if _, ok := names.find(""); ok || names.len() != 0 || names.get("") != nil {
		t.Fatal("nonempty nil table")
	}
	names.remove("x")
	names = newNameTable[*viewMeta](0)
	names.set("", nil)
	if v, ok := names.find(""); !ok || v != nil {
		t.Fatal("missing null entry")
	}
	v := &viewMeta{}
	names.set("", v)
	if names.len() != 1 || names.get("") != v {
		t.Fatal("replacement changed membership")
	}
}

func TestNameTableDeleteDuringScanAndRestore(t *testing.T) {
	names := newNameTable[int](0)
	keys := []string{"", "x", "X", "x\x00", "é", "a.b", "docs", "v", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"}
	for i, k := range keys {
		names.set(k, i)
	}
	clone := names.clone()
	snap := names.snapshot()
	names.remove("x")
	names.set("x", 100)
	if clone.get("x") != 1 || names.get("x") != 100 {
		t.Fatal("clone shared mutable entries")
	}
	names.remove("not present")
	visited := 0
	for name, i := range names.all {
		visited++
		if i%2 == 0 {
			names.remove(name)
		}
	}
	if visited != len(keys) {
		t.Fatalf("visited %d entries, want %d", visited, len(keys))
	}
	for i, k := range keys {
		v, ok := names.find(k)
		if want := i%2 != 0 && k != "x"; ok != want || ok && v != i {
			t.Fatalf("lookup %q after removal = %d, %t", k, v, ok)
		}
	}
	names = restoreNamedMeta(names, snap, false)
	for i, k := range keys {
		if v, ok := names.find(k); !ok || v != i {
			t.Fatalf("lookup %q after restore = %d, %t", k, v, ok)
		}
	}
	names.reset()
	if names.len() != 0 || names.index.Len() != 0 || clone.len() != len(keys) {
		t.Fatal("reset changed the wrong table")
	}
}

func TestNameTableZeroAllocReuse(t *testing.T) {
	keys := []string{"accounts", "events", "logs", "regions", "items", "parts", "orders", "addresses", "prices", "users", "suppliers", "views"}
	for _, n := range []int{1, 8, len(keys)} {
		names := newNameTable[int](n)
		allocs := testing.AllocsPerRun(200, func() {
			for i, k := range keys[:n] {
				names.set(k, i)
			}
			for i, k := range keys[:n] {
				names.set(k, i+1)
				if v, ok := names.find(k); !ok || v != i+1 {
					t.Fatal(k)
				}
			}
			if _, ok := names.find("missing"); ok {
				t.Fatal("unexpected hit")
			}
			names.reset()
		})
		if allocs != 0 {
			t.Fatalf("reuse of %d names allocated %.2f times", n, allocs)
		}
	}
}
