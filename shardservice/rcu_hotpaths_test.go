package shardservice

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func rcuTestGroup(id uint64) raftmember.GroupKey {
	var g raftmember.GroupKey
	g.ClusterID[0] = 1
	binary.BigEndian.PutUint64(g.GroupID[:8], id)
	return g
}

func rcuTestOwner(id uint64) RowLockOwnerID {
	var owner RowLockOwnerID
	binary.BigEndian.PutUint64(owner[:8], id)
	return owner
}

func rcuTestKey(id uint64) []byte {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], id)
	return key[:]
}

func rcuTestAuth(id uint64) serviceauthz.Authority {
	var auth serviceauthz.Authority
	binary.BigEndian.PutUint64(auth.Node[:8], id)
	auth.Generation = 1
	return auth
}

func TestShardServiceRCUZeroAllocs(t *testing.T) {
	t.Run("stmt_cache_key_empty_params", func(t *testing.T) {
		sql := "SELECT id, val FROM users WHERE id = ?"
		var scratch [64]byte
		allocs := alloctest.PerRun(100, func() {
			k, ok := shardStmtCacheKey(sql, nil, false, scratch[:0])
			if !ok || k.sql == "" {
				t.Fatal("expected cacheable key")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("stmt_cache_key_with_params", func(t *testing.T) {
		sql := "SELECT id, val FROM users WHERE id = ? AND flag = ?"
		params := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeBool}
		var scratch [64]byte
		allocs := alloctest.PerRun(100, func() {
			k, ok := shardStmtCacheKey(sql, params, false, scratch[:0])
			if !ok || k.sql == "" {
				t.Fatal("expected cacheable key")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("sql_cursor_len_empty", func(t *testing.T) {
		var r sqlCursorRegistry
		allocs := alloctest.PerRun(100, func() {
			if r.Len() != 0 {
				t.Fatal("expected 0")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("sql_cursor_acquire_finish", func(t *testing.T) {
		var r sqlCursorRegistry
		auth := rcuTestAuth(1)
		fence := ReplicatedFence{Group: rcuTestGroup(1)}
		c := &sqlCursor{authority: auth, fence: fence, sql: "SELECT 1"}
		r.register(c)
		r.finish(c, true)
		defer r.closeAll()

		req := &ReplicatedRequest{Fence: fence, Authority: auth}
		inner := &ShardRequest{
			Authority: auth,
			SQL:       "SELECT 1",
			Cursor:    SQLCursorRequest{Op: SQLCursorNext, ID: c.id},
		}
		got, err := r.acquire(req, inner)
		if err != nil || got != c {
			t.Fatalf("warmup acquire: got=%v err=%v", got, err)
		}
		r.finish(got, true)

		allocs := alloctest.PerRun(100, func() {
			cur, err := r.acquire(req, inner)
			if err != nil || cur != c {
				t.Fatalf("acquire: cur=%v err=%v", cur, err)
			}
			r.finish(cur, true)
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("row_lock_get_group", func(t *testing.T) {
		m := NewRowLockManager()
		g := rcuTestGroup(7)
		_ = m.getOrCreateGroup(g, 1)
		allocs := alloctest.PerRun(100, func() {
			if m.getGroup(g) == nil {
				t.Fatal("expected group")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("row_lock_renew", func(t *testing.T) {
		m := NewRowLockManager()
		g := rcuTestGroup(1)
		owner := rcuTestOwner(1)
		_, err := m.Acquire(context.Background(), g, 1, ReplicatedRowLockRequest{
			Action:   RowLockActionAcquire,
			OwnerID:  owner,
			OwnerTS:  1,
			Strength: RowLockStrengthUpdate,
			WaitMode: RowLockWaitNoWait,
			Keys:     []ReplicatedRowLockKey{{Relation: 1, Key: rcuTestKey(1)}},
		})
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		allocs := alloctest.PerRun(100, func() {
			res, err := m.Renew(g, 1, owner, 30000)
			if err != nil || !res.OwnerActive {
				t.Fatalf("Renew: res=%+v err=%v", res, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("row_lock_gate_write_disjoint", func(t *testing.T) {
		m := NewRowLockManager()
		g := rcuTestGroup(1)
		owner := rcuTestOwner(1)
		_, err := m.Acquire(context.Background(), g, 1, ReplicatedRowLockRequest{
			Action:   RowLockActionAcquire,
			OwnerID:  owner,
			OwnerTS:  1,
			Strength: RowLockStrengthUpdate,
			WaitMode: RowLockWaitNoWait,
			Keys:     []ReplicatedRowLockKey{{Relation: 1, Key: rcuTestKey(1)}},
		})
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		view := testMutationCommandView(t, 1, rcuTestKey(9999))
		ctx := context.Background()
		allocs := alloctest.PerRun(100, func() {
			if err := m.GateWrite(ctx, g, 1, rcuTestOwner(2), view, 0); err != nil {
				t.Fatalf("GateWrite: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("row_lock_release_missing_owner", func(t *testing.T) {
		m := NewRowLockManager()
		g := rcuTestGroup(1)
		owner := rcuTestOwner(1)
		_, err := m.Acquire(context.Background(), g, 1, ReplicatedRowLockRequest{
			Action:   RowLockActionAcquire,
			OwnerID:  owner,
			OwnerTS:  1,
			Strength: RowLockStrengthUpdate,
			WaitMode: RowLockWaitNoWait,
			Keys:     []ReplicatedRowLockKey{{Relation: 1, Key: rcuTestKey(1)}},
		})
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		other := rcuTestOwner(99)
		allocs := alloctest.PerRun(100, func() {
			m.ReleaseAll(g, 1, other)
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
}

func TestShardServiceRCUConcurrentStress(t *testing.T) {
	t.Run("sql_cursor_registry_16g", func(t *testing.T) {
		var r sqlCursorRegistry
		defer r.closeAll()
		const workers = 16
		const iters = 300
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				auth := rcuTestAuth(uint64(id + 1))
				fence := ReplicatedFence{Group: rcuTestGroup(uint64(id + 1))}
				for i := 0; i < iters; i++ {
					c := &sqlCursor{authority: auth, fence: fence, sql: "SELECT 1"}
					r.register(c)
					r.finish(c, true)
					req := &ReplicatedRequest{Fence: fence, Authority: auth}
					inner := &ShardRequest{
						Authority: auth,
						SQL:       "SELECT 1",
						Cursor:    SQLCursorRequest{Op: SQLCursorNext, ID: c.id},
					}
					got, err := r.acquire(req, inner)
					if err != nil || got != c {
						t.Errorf("worker %d iter %d acquire: got=%v err=%v", id, i, got, err)
						return
					}
					if i%3 == 0 {
						r.finish(got, true)
						inner.Cursor.Op = SQLCursorClose
						r.remove(req, inner)
					} else {
						r.finish(got, false)
					}
					_ = r.Len()
				}
			}(w)
		}
		wg.Wait()
		r.expire()
		if got := r.Len(); got != 0 {
			t.Fatalf("remaining cursors = %d, want 0", got)
		}
	})

	t.Run("row_lock_manager_16g", func(t *testing.T) {
		m := NewRowLockManager()
		const workers = 16
		const iters = 250
		g := rcuTestGroup(1)
		ctx := context.Background()
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				owner := rcuTestOwner(uint64(id + 1))
				key1 := rcuTestKey(uint64(id*2 + 1))
				key2 := rcuTestKey(uint64(id*2 + 2))
				keys := []ReplicatedRowLockKey{
					{Relation: 1, Key: key1},
					{Relation: 1, Key: key2},
				}
				disjointView := testMutationCommandView(t, 1, rcuTestKey(uint64(10000+id)))
				for i := 0; i < iters; i++ {
					res, err := m.Acquire(ctx, g, 1, ReplicatedRowLockRequest{
						Action:   RowLockActionAcquire,
						OwnerID:  owner,
						OwnerTS:  uint64(i + 1),
						OwnerTag: uint64(id + 1),
						Strength: RowLockStrengthUpdate,
						WaitMode: RowLockWaitNoWait,
						Keys:     keys,
					})
					if err != nil || !res.OwnerActive || res.AcquiredCount != 2 {
						t.Errorf("worker %d iter %d Acquire: res=%+v err=%v", id, i, res, err)
						return
					}
					if res, err := m.Renew(g, 1, owner, 30000); err != nil || !res.OwnerActive {
						t.Errorf("worker %d iter %d Renew: res=%+v err=%v", id, i, res, err)
						return
					}
					if res, err := m.Verify(g, 1, owner, keys); err != nil || res.AcquiredCount != 2 {
						t.Errorf("worker %d iter %d Verify: res=%+v err=%v", id, i, res, err)
						return
					}
					if err := m.GateWrite(ctx, g, 1, rcuTestOwner(uint64(100+id)), disjointView, 0); err != nil {
						t.Errorf("worker %d iter %d GateWrite: %v", id, i, err)
						return
					}
					if i%2 == 0 {
						if _, err := m.Release(g, 1, owner, keys[:1]); err != nil {
							t.Errorf("worker %d iter %d partial Release: %v", id, i, err)
							return
						}
						m.ReleaseAll(g, 1, owner)
					} else {
						if _, err := m.Release(g, 1, owner, nil); err != nil {
							t.Errorf("worker %d iter %d Release all: %v", id, i, err)
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()
		if got := m.ActiveCount(); got != 0 {
			t.Fatalf("ActiveCount = %d, want 0", got)
		}
	})

	t.Run("row_lock_manager_expiry_and_term_drop_race", func(t *testing.T) {
		m := NewRowLockManager()
		var nowNs atomic.Int64
		nowNs.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
		m.SetClock(func() time.Time { return time.Unix(0, nowNs.Load()) })
		g := rcuTestGroup(2)
		ctx := context.Background()

		var wg sync.WaitGroup
		wg.Add(8)
		for w := 0; w < 6; w++ {
			go func(id int) {
				defer wg.Done()
				owner := rcuTestOwner(uint64(id + 1))
				for i := 0; i < 200; i++ {
					_, err := m.Acquire(ctx, g, 1, ReplicatedRowLockRequest{
						Action:     RowLockActionAcquire,
						OwnerID:    owner,
						OwnerTS:    uint64(i + 1),
						Strength:   RowLockStrengthUpdate,
						WaitMode:   RowLockWaitNoWait,
						LeaseTTLMs: 10,
						Keys:       []ReplicatedRowLockKey{{Relation: 1, Key: rcuTestKey(uint64(id*10 + i%5))}},
					})
					if err != nil && err != ErrRowLocked && err != ErrRowLockStaleTerm {
						t.Errorf("Acquire err: %v", err)
					}
					_, _ = m.Renew(g, 1, owner, 10)
					m.ReleaseAll(g, 1, owner)
				}
			}(w)
		}
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				nowNs.Add(int64(5 * time.Millisecond))
				_ = m.ReapExpired(time.Time{})
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_ = m.getOrCreateGroup(rcuTestGroup(uint64(100+i)), 1)
			}
		}()
		wg.Wait()
	})
}

func BenchmarkSQLCursorLenEmpty(b *testing.B) {
	var r sqlCursorRegistry
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if r.Len() != 0 {
				b.Fatal("unexpected")
			}
		}
	})
}

func BenchmarkSQLCursorAcquireFinish(b *testing.B) {
	var r sqlCursorRegistry
	defer r.closeAll()
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		auth := rcuTestAuth(id)
		fence := ReplicatedFence{Group: rcuTestGroup(id)}
		c := &sqlCursor{authority: auth, fence: fence, sql: "SELECT 1"}
		r.register(c)
		r.finish(c, true)
		req := &ReplicatedRequest{Fence: fence, Authority: auth}
		inner := &ShardRequest{
			Authority: auth,
			SQL:       "SELECT 1",
			Cursor:    SQLCursorRequest{Op: SQLCursorNext, ID: c.id},
		}
		for pb.Next() {
			got, err := r.acquire(req, inner)
			if err != nil || got != c {
				b.Fatalf("acquire: got=%v err=%v", got, err)
			}
			r.finish(got, true)
		}
	})
}

func BenchmarkSQLCursorRegisterClose(b *testing.B) {
	var r sqlCursorRegistry
	defer r.closeAll()
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		auth := rcuTestAuth(id)
		fence := ReplicatedFence{Group: rcuTestGroup(id)}
		c := &sqlCursor{authority: auth, fence: fence, sql: "SELECT 1"}
		for pb.Next() {
			r.register(c)
			r.finish(c, false)
		}
	})
}

func BenchmarkRowLockGetGroup(b *testing.B) {
	m := NewRowLockManager()
	groups := [16]raftmember.GroupKey{}
	for i := range groups {
		groups[i] = rcuTestGroup(uint64(i + 1))
		_ = m.getOrCreateGroup(groups[i], 1)
	}
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		g := groups[workerSeq.Add(1)&15]
		for pb.Next() {
			if m.getGroup(g) == nil {
				b.Fatal("nil group")
			}
		}
	})
}

func BenchmarkRowLockAcquireRelease(b *testing.B) {
	m := NewRowLockManager()
	g := rcuTestGroup(1)
	ctx := context.Background()
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		owner := rcuTestOwner(id)
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], id)
		keys := []ReplicatedRowLockKey{{Relation: 1, Key: key[:]}}
		req := ReplicatedRowLockRequest{
			Action:   RowLockActionAcquire,
			OwnerID:  owner,
			OwnerTS:  id,
			Strength: RowLockStrengthUpdate,
			WaitMode: RowLockWaitNoWait,
			Keys:     keys,
		}
		for pb.Next() {
			if _, err := m.Acquire(ctx, g, 1, req); err != nil {
				b.Fatalf("Acquire: %v", err)
			}
			m.ReleaseAll(g, 1, owner)
		}
	})
}

func BenchmarkRowLockRenew(b *testing.B) {
	m := NewRowLockManager()
	g := rcuTestGroup(1)
	ctx := context.Background()
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		owner := rcuTestOwner(id)
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], id)
		_, err := m.Acquire(ctx, g, 1, ReplicatedRowLockRequest{
			Action:   RowLockActionAcquire,
			OwnerID:  owner,
			OwnerTS:  id,
			Strength: RowLockStrengthUpdate,
			WaitMode: RowLockWaitNoWait,
			Keys:     []ReplicatedRowLockKey{{Relation: 1, Key: key[:]}},
		})
		if err != nil {
			b.Fatalf("Acquire: %v", err)
		}
		for pb.Next() {
			res, err := m.Renew(g, 1, owner, 30000)
			if err != nil || !res.OwnerActive {
				b.Fatalf("Renew: res=%+v err=%v", res, err)
			}
		}
		m.ReleaseAll(g, 1, owner)
	})
}

func BenchmarkRowLockGateWriteDisjoint(b *testing.B) {
	m := NewRowLockManager()
	g := rcuTestGroup(1)
	ctx := context.Background()
	_, err := m.Acquire(ctx, g, 1, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  rcuTestOwner(1),
		OwnerTS:  1,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{{Relation: 1, Key: rcuTestKey(1)}},
	})
	if err != nil {
		b.Fatalf("Acquire: %v", err)
	}
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		view := testMutationCommandView(b, 1, rcuTestKey(100000+id))
		owner := rcuTestOwner(1000 + id)
		for pb.Next() {
			if err := m.GateWrite(ctx, g, 1, owner, view, 0); err != nil {
				b.Fatalf("GateWrite: %v", err)
			}
		}
	})
}
