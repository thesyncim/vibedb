package pgwire

import "testing"

func TestFlatTablesDeleteCollisions(t *testing.T) {
	t.Run("pgIntMap", func(t *testing.T) {
		var m pgIntMap[int]
		const n = 200
		for i := -10; i < n-10; i++ {
			if !m.set(i, i*3) {
				t.Fatalf("set(%d) reported existing", i)
			}
		}
		for i := -10; i < n-10; i += 2 {
			if !m.delete(i) {
				t.Fatalf("delete(%d) returned false", i)
			}
		}
		for i := -10; i < n-10; i++ {
			v, ok := m.get(i)
			if i%2 == 0 {
				if ok {
					t.Fatalf("get(%d) found deleted key with val %d", i, v)
				}
			} else if !ok || v != i*3 {
				t.Fatalf("get(%d) = (%d, %v), want (%d, true)", i, v, ok, i*3)
			}
		}
	})

	t.Run("pgUint64Map", func(t *testing.T) {
		var m pgUint64Map[uint32]
		const n = 200
		for i := uint64(1); i <= n; i++ {
			if !m.set(i, uint32(i+100)) {
				t.Fatalf("set(%d) reported existing", i)
			}
		}
		for i := uint64(1); i <= n; i++ {
			if i%3 != 0 {
				if !m.delete(i) {
					t.Fatalf("delete(%d) returned false", i)
				}
			}
		}
		for i := uint64(1); i <= n; i++ {
			v, ok := m.get(i)
			if i%3 == 0 {
				if !ok || v != uint32(i+100) {
					t.Fatalf("get(%d) = (%d, %v), want (%d, true)", i, v, ok, uint32(i+100))
				}
			} else if ok {
				t.Fatalf("get(%d) found deleted key", i)
			}
		}
	})

	t.Run("pidSessionTable", func(t *testing.T) {
		var tbl pidSessionTable
		const n = 200
		sessions := make([]session, n+1)
		for i := int32(1); i <= n; i++ {
			tbl.set(i, &sessions[i])
		}
		for i := int32(1); i <= n; i++ {
			tbl.delete(i)
			for j := i + 1; j <= n; j++ {
				if got := tbl.get(j); got != &sessions[j] {
					t.Fatalf("after deleting %d, get(%d) = %p, want %p", i, j, got, &sessions[j])
				}
			}
		}
		if tbl.len() != 0 {
			t.Fatalf("len = %d, want 0", tbl.len())
		}
	})
}
