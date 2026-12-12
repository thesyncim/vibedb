package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestRBACStoreFileAndReplicatedCAS(t *testing.T) {
	ctx := context.Background()
	hash, err := sqldriver.HashSCRAMSHA256("cluster-role-secret")
	if err != nil {
		t.Fatalf("HashSCRAMSHA256: %v", err)
	}
	validUntil := time.Date(2036, 5, 1, 0, 0, 0, 0, time.UTC)

	initial := sqldriver.RBACCatalogSnapshot{
		Generation: 1,
		Roles: []sqldriver.RBACRole{
			{
				Name:         "app_reader",
				CanLogin:     true,
				Inherit:      true,
				ConnLimit:    -1,
				PasswordHash: hash,
				ValidUntil:   &validUntil,
			},
		},
		Grants: []sqldriver.RBACGrant{
			{
				Grantee:    "app_reader",
				ObjectKind: sqldriver.RBACObjectTable,
				ObjectName: "orders",
				Privileges: uint8(sqlast.PrivSelect),
			},
		},
	}

	runStoreContract := func(t *testing.T, store RBACStore) {
		t.Helper()
		empty, err := store.Load(ctx)
		if err != nil || empty.Generation != 0 {
			t.Fatalf("empty Load = (%+v, %v)", empty, err)
		}
		if gen, err := store.Generation(ctx); err != nil || gen != 0 {
			t.Fatalf("empty Generation = (%d, %v)", gen, err)
		}
		saved1, err := store.SaveCAS(ctx, 0, initial)
		if err != nil || saved1.Generation != 1 {
			t.Fatalf("SaveCAS 0->1 = (%+v, %v)", saved1, err)
		}
		obs, err := store.SaveCAS(ctx, 0, initial)
		if !errors.Is(err, sqldriver.ErrRBACCASConflict) || obs.Generation != 1 {
			t.Fatalf("duplicate create CAS = (%+v, %v), want ErrRBACCASConflict", obs, err)
		}
		next := saved1.Clone()
		next.Generation = 2
		next.Roles = append(next.Roles, sqldriver.RBACRole{
			Name:      "app_writer",
			CanLogin:  true,
			Inherit:   true,
			ConnLimit: 4,
			MemberOf:  []string{"app_reader"},
		})
		saved2, err := store.SaveCAS(ctx, 1, next)
		if err != nil || saved2.Generation != 2 || len(saved2.Roles) != 2 {
			t.Fatalf("SaveCAS 1->2 = (%+v, %v)", saved2, err)
		}
		obs, err = store.SaveCAS(ctx, 1, next)
		if !errors.Is(err, sqldriver.ErrRBACCASConflict) || obs.Generation != 2 {
			t.Fatalf("stale CAS(1) = (%+v, %v), want ErrRBACCASConflict with gen=2", obs, err)
		}
	}

	t.Run("FileRBACStoreDurabilityAndCorruption", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "gateway.rbac")
		s1, err := NewFileRBACStore(path)
		if err != nil {
			t.Fatalf("NewFileRBACStore: %v", err)
		}
		runStoreContract(t, s1)

		// Restart against the same file.
		s2, err := NewFileRBACStore(path)
		if err != nil {
			t.Fatalf("reopen FileRBACStore: %v", err)
		}
		reloaded, err := s2.Load(ctx)
		if err != nil {
			t.Fatalf("Load after restart: %v", err)
		}
		if reloaded.Generation != 2 || len(reloaded.Roles) != 2 || len(reloaded.Grants) != 1 {
			t.Fatalf("reloaded = %+v", reloaded)
		}
		r, ok := reloaded.RoleByName("app_reader")
		if !ok || r.PasswordHash != hash || r.ValidUntil == nil || !r.ValidUntil.Equal(validUntil) {
			t.Fatalf("app_reader after restart = (%+v, %v)", r, ok)
		}

		// Bitflip corruption must fail closed with ErrCorruptRBACState.
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		raw[len(raw)-1] ^= 0x01
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if _, err := s2.Load(ctx); !errors.Is(err, sqldriver.ErrCorruptRBACState) {
			t.Fatalf("corrupted Load err = %v, want ErrCorruptRBACState", err)
		}
	})

	t.Run("ReplicatedRBACStoreCASAndCorruption", func(t *testing.T) {
		if _, err := NewReplicatedRBACStore(nil, ""); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("nil backend err = %v, want ErrInvalidConfig", err)
		}
		backend := newMemByteCASBackend()
		storeA, err := NewReplicatedRBACStore(backend, "")
		if err != nil {
			t.Fatalf("NewReplicatedRBACStore A: %v", err)
		}
		storeB, err := NewReplicatedRBACStore(backend, "")
		if err != nil {
			t.Fatalf("NewReplicatedRBACStore B: %v", err)
		}
		runStoreContract(t, storeA)

		// Gateway B sharing the same ReplicatedCASBackend observes gen=2 immediately.
		seenByB, err := storeB.Load(ctx)
		if err != nil || seenByB.Generation != 2 || len(seenByB.Roles) != 2 {
			t.Fatalf("Gateway B Load = (%+v, %v), want gen=2 roles=2", seenByB, err)
		}

		// Concurrent CAS contention across multiple goroutines sharing ReplicatedRBACStore.
		const concurrent = 8
		var wg sync.WaitGroup
		wg.Add(concurrent)
		for i := 0; i < concurrent; i++ {
			roleName := fmt.Sprintf("rep_role_%02d", i)
			targetStore := storeA
			if i%2 == 1 {
				targetStore = storeB
			}
			go func() {
				defer wg.Done()
				for {
					cur, err := targetStore.Load(ctx)
					if err != nil {
						t.Errorf("Load: %v", err)
						return
					}
					next, changed, err := sqldriver.ApplyCreateRole(cur, &sqlast.CreateRoleStmt{
						Name:      roleName,
						Login:     true,
						Inherit:   true,
						ConnLimit: -1,
					})
					if err != nil || !changed {
						t.Errorf("ApplyCreateRole(%s): changed=%v err=%v", roleName, changed, err)
						return
					}
					_, casErr := targetStore.SaveCAS(ctx, cur.Generation, next)
					if errors.Is(casErr, sqldriver.ErrRBACCASConflict) {
						continue
					}
					if casErr != nil {
						t.Errorf("SaveCAS(%s): %v", roleName, casErr)
					}
					return
				}
			}()
		}
		wg.Wait()

		finalSnap, err := storeA.Load(ctx)
		if err != nil {
			t.Fatalf("final Load: %v", err)
		}
		wantRoles := 2 + concurrent
		if finalSnap.Generation != uint64(wantRoles) || len(finalSnap.Roles) != wantRoles {
			t.Fatalf("final replicated snap = (gen=%d, roles=%d), want (%d, %d)",
				finalSnap.Generation, len(finalSnap.Roles), wantRoles, wantRoles)
		}

		// Corrupt raw record in consensus backend -> Load fails closed with ErrCorruptRBACState.
		backend.mu.Lock()
		backend.data[defaultReplicatedRBACKey][0] ^= 0xff
		backend.mu.Unlock()
		if _, err := storeB.Load(ctx); !errors.Is(err, sqldriver.ErrCorruptRBACState) {
			t.Fatalf("corrupted ReplicatedRBACStore Load err = %v, want ErrCorruptRBACState", err)
		}
	})
}
