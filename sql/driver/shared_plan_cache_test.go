package driver

import (
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func TestSharedPlanCacheReuseDDLRBACTempAndConcurrency(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "shared_plan.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	admin, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("admin session: %v", err)
	}
	defer func() { _ = admin.Close() }()

	if _, err := admin.Exec(ctx, `CREATE TABLE accounts (
		id BIGINT PRIMARY KEY,
		balance BIGINT,
		label TEXT
	) USING columnar`); err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE TABLE items (
		tenant BIGINT,
		a TEXT,
		b TEXT,
		val TEXT,
		PRIMARY KEY (tenant, a, b)
	) USING columnar`); err != nil {
		t.Fatalf("create items: %v", err)
	}
	for i := 1; i <= 64; i++ {
		if _, err := admin.Exec(ctx, fmt.Sprintf(
			"INSERT INTO accounts (id, balance, label) VALUES (%d, %d, 'acct-%d')",
			i, i*100, i,
		)); err != nil {
			t.Fatalf("insert account %d: %v", i, err)
		}
		uA := fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		uB := fmt.Sprintf("11111111-1111-4000-8000-%012d", i)
		if _, err := admin.Exec(ctx, fmt.Sprintf(
			"INSERT INTO items (tenant, a, b, val) VALUES (%d, '%s', '%s', 'v-%d')",
			i%4, uA, uB, i,
		)); err != nil {
			t.Fatalf("insert item %d: %v", i, err)
		}
	}

	pc := admin.conn.db.ensurePlanCache()
	h0, _ := pc.Stats()

	// 1. Multi-connection sharing: 16 connections running 200 distinct queries.
	// First pass warms; second pass must hit sharedPlanCache cleanly.
	queries := make([]string, 200)
	for i := range queries {
		switch i % 4 {
		case 0:
			queries[i] = fmt.Sprintf("SELECT id, balance FROM accounts WHERE id = %d", (i%64)+1)
		case 1:
			queries[i] = fmt.Sprintf("SELECT balance FROM accounts WHERE id = $1 AND balance >= %d", i)
		case 2:
			queries[i] = fmt.Sprintf("SELECT COUNT(*) FROM accounts WHERE balance >= %d", i)
		default:
			queries[i] = fmt.Sprintf("SELECT id, label FROM accounts WHERE id = $1 OR balance = %d", i)
		}
	}
	for pass := range 2 {
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for g := range 16 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				s, sErr := db.NewSession(ctx)
				if sErr != nil {
					errs <- sErr
					return
				}
				defer func() { _ = s.Close() }()
				for j := range 50 {
					q := queries[(id*13+j+pass*7)%len(queries)]
					p, pErr := s.Prepare(ctx, q)
					if pErr != nil {
						errs <- fmt.Errorf("pass %d prepare %q: %w", pass, q, pErr)
						return
					}
					if err := p.Close(); err != nil {
						errs <- err
						return
					}
				}
			}(g)
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			t.Fatal(e)
		}
	}
	h1, _ := pc.Stats()
	if h1 <= h0 {
		t.Fatalf("expected sharedPlanCache hits after multi-conn warmup, got before=%d after=%d", h0, h1)
	}

	// 2. SharedPointPlan concurrency + 0 warm allocs (single int64 PK & composite PK).
	pSingle, err := admin.Prepare(ctx, `SELECT id, balance FROM accounts WHERE id = $1`)
	if err != nil {
		t.Fatalf("prepare single: %v", err)
	}
	spSingle := pSingle.SharedPointPlan()
	if spSingle == nil {
		t.Fatal("expected non-nil SharedPointPlan for single int64 PK")
	}
	if err := pSingle.Close(); err != nil {
		t.Fatalf("close single: %v", err)
	}

	pComp, err := admin.Prepare(ctx, `SELECT val FROM items WHERE tenant = $1 AND a = $2 AND b = $3`)
	if err != nil {
		t.Fatalf("prepare comp: %v", err)
	}
	spComp := pComp.SharedPointPlan()
	if spComp == nil {
		t.Fatal("expected non-nil SharedPointPlan for composite PK")
	}
	if err := pComp.Close(); err != nil {
		t.Fatalf("close comp: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s, sErr := db.NewSession(ctx)
			if sErr != nil {
				errs <- sErr
				return
			}
			defer func() { _ = s.Close() }()
			buf := make([]byte, 0, 256)
			for i := 1; i <= 32; i++ {
				pk := int64((id+i)%64 + 1)
				var handled bool
				var rows int64
				var e error
				buf, rows, handled, e = s.ExecSharedPointPGv3Int64(ctx, spSingle, buf[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, [2]int64{pk}, 1)
				if e != nil || !handled || rows != 1 {
					errs <- fmt.Errorf("shared single: rows=%d handled=%v err=%v", rows, handled, e)
					return
				}
				uA := fmt.Sprintf("00000000-0000-4000-8000-%012d", pk)
				uB := fmt.Sprintf("11111111-1111-4000-8000-%012d", pk)
				var pkBin [8]byte
				binary.BigEndian.PutUint64(pkBin[:], uint64(pk%4))
				var params [DirectWireMaxParams]DirectWireParam
				params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: pkBin[:]}
				params[1] = DirectWireParam{Raw: []byte(uA)}
				params[2] = DirectWireParam{Raw: []byte(uB)}
				buf, rows, handled, e = s.ExecSharedPointPGv3Params(ctx, spComp, buf[:0], []int32{pgDirectOIDText}, []int16{0}, &params, 3)
				if e != nil || !handled || rows != 1 {
					errs <- fmt.Errorf("shared comp: rows=%d handled=%v err=%v", rows, handled, e)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	if !raceDetectorEnabled() {
		buf := make([]byte, 0, 256)
		oidsSingle := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
		fmtsSingle := []int16{1, 1}
		if _, _, _, err := admin.ExecSharedPointPGv3Int64(ctx, spSingle, buf[:0], oidsSingle, fmtsSingle, [2]int64{7}, 1); err != nil {
			t.Fatal(err)
		}
		if allocs := testing.AllocsPerRun(100, func() {
			var err error
			buf, _, _, err = admin.ExecSharedPointPGv3Int64(ctx, spSingle, buf[:0], oidsSingle, fmtsSingle, [2]int64{7}, 1)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("ExecSharedPointPGv3Int64 allocs = %.2f, want 0", allocs)
		}

		uA := []byte("00000000-0000-4000-8000-000000000007")
		uB := []byte("11111111-1111-4000-8000-000000000007")
		var pkBin [8]byte
		binary.BigEndian.PutUint64(pkBin[:], 3)
		var params [DirectWireMaxParams]DirectWireParam
		params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: pkBin[:]}
		params[1] = DirectWireParam{Raw: uA}
		params[2] = DirectWireParam{Raw: uB}
		oidsComp := []int32{pgDirectOIDText}
		fmtsComp := []int16{0}
		if _, _, _, err := admin.ExecSharedPointPGv3Params(ctx, spComp, buf[:0], oidsComp, fmtsComp, &params, 3); err != nil {
			t.Fatal(err)
		}
		if allocs := testing.AllocsPerRun(100, func() {
			var err error
			buf, _, _, err = admin.ExecSharedPointPGv3Params(ctx, spComp, buf[:0], oidsComp, fmtsComp, &params, 3)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("ExecSharedPointPGv3Params allocs = %.2f, want 0", allocs)
		}
	}

	// 3. RBAC isolation: unprivileged role must be rejected on both pooled plan and SharedPointPlan.
	if _, err := admin.Exec(ctx, `CREATE ROLE reader`); err != nil {
		t.Fatalf("create role: %v", err)
	}
	unpriv, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("unpriv session: %v", err)
	}
	defer func() { _ = unpriv.Close() }()
	if _, err := unpriv.Exec(ctx, `SET ROLE reader`); err != nil {
		t.Fatalf("set role: %v", err)
	}
	var dst []byte
	if _, _, handled, err := unpriv.ExecSharedPointPGv3Int64(ctx, spSingle, dst, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, [2]int64{1}, 1); err == nil || !handled {
		t.Fatalf("expected RBAC error for unprivileged role on SharedPointPlan, got handled=%v err=%v", handled, err)
	}
	pUnpriv, err := unpriv.Prepare(ctx, `SELECT id, balance FROM accounts WHERE id = $1`)
	if err != nil {
		t.Fatalf("prepare unpriv: %v", err)
	}
	defer func() { _ = pUnpriv.Close() }()
	var cur Cursor
	if err := pUnpriv.QueryInto(ctx, []any{int64(1)}, &cur); err == nil {
		_ = cur.Close()
		t.Fatal("expected RBAC error for unprivileged role executing pooled plan")
	}

	// 4. Temp-table shadowing returns PublishedCatalogEpoch() == 0 and bypasses shared cache.
	tempSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("temp session: %v", err)
	}
	defer func() { _ = tempSess.Close() }()
	if tempSess.PublishedCatalogEpoch() == 0 {
		t.Fatal("expected non-zero PublishedCatalogEpoch on clean session")
	}
	if _, err := tempSess.Exec(ctx, `CREATE TEMP TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT)`); err != nil {
		t.Fatalf("create temp: %v", err)
	}
	if tempSess.PublishedCatalogEpoch() != 0 {
		t.Fatal("expected PublishedCatalogEpoch() == 0 with active temp table")
	}

	// 5. DDL invalidation: ALTER TABLE invalidates old SharedPointPlan immediately.
	if _, err := admin.Exec(ctx, `ALTER TABLE accounts ADD COLUMN extra BIGINT`); err != nil {
		t.Fatalf("alter table: %v", err)
	}
	if _, _, handled, err := admin.ExecSharedPointPGv3Int64(ctx, spSingle, dst, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, [2]int64{1}, 1); handled || err != nil {
		t.Fatalf("expected stale SharedPointPlan to decline after DDL, got handled=%v err=%v", handled, err)
	}

	// 6. Byte budget never exceeded under distinct-query churn.
	if got := pc.cache.Bytes(); got > defaultSharedPlanCacheBytes {
		t.Fatalf("planCache Bytes() = %d > budget %d", got, defaultSharedPlanCacheBytes)
	}
}
