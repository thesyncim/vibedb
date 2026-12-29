//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package clusterdriver

import (
	"bytes"
	"context"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"golang.org/x/sys/unix"
)

func TestReplicatedColdSnapshotOpenWaitsOnlyForKernelWriterRelease(t *testing.T) {
	path, db, binding, _ := prepareReplicatedTestRoot(t, "cold-lock", false)
	base := requireReplicatedShardStoreBind(t, db, binding, "docs")
	reserved, err := NewReplicatedChildApplyIdentity(base, strings.Repeat("a", 64), strings.Repeat("b", 64), testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.PrepareReplicatedSnapshotTarget(base, reserved); err != nil {
		t.Fatal(err)
	}
	dbCore, _ := db.StoreOps()
	th, _ := dbCore.LookupTableHost("docs")
	collectionPath := dbCore.TablePathForMeta(th.Meta())
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err := os.OpenFile(collectionPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	defer unix.Flock(int(owner.Fd()), unix.LOCK_UN)
	if opened, err := OpenReplicatedSnapshotTarget(path, base, reserved); !errors.Is(err, storeio.ErrWriterLocked) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("default cold open did not retain nonblocking lock admission: %v", err)
	}
	type result struct {
		db  *Database
		err error
	}
	completed := make(chan result, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		opened, err := OpenReplicatedSnapshotTarget(path, base, reserved, ReplicatedOpenOptions{
			WriterLockContext: ctx, WriterLockDeadline: time.Now().Add(time.Second),
		})
		completed <- result{opened, err}
	}()
	select {
	case got := <-completed:
		if got.db != nil {
			_ = got.db.Close()
		}
		t.Fatalf("cold open returned before kernel lock release: %v", got.err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	got := <-completed
	if got.err != nil || got.db == nil {
		t.Fatalf("cold restart did not acquire the released lock: %v", got.err)
	}
	defer got.db.Close()
	if _, err := got.db.NewSession(t.Context()); !errors.Is(err, ErrReplicatedChildStageBusy) {
		t.Fatalf("cold lock waiting authorized ordinary SQL: %v", err)
	}
}

func TestReplicatedOpeningOptionsAreExplicitAndBounded(t *testing.T) {
	ctx := context.Background()
	deadline := time.Now().Add(time.Second)
	want := ReplicatedOpenOptions{WriterLockContext: ctx, WriterLockDeadline: deadline}
	got, err := replicatedOpeningOptions([]ReplicatedOpenOptions{want})
	if err != nil || got != want {
		t.Fatalf("policy lost original deadline/context: %+v %v", got, err)
	}
	for _, options := range [][]ReplicatedOpenOptions{
		{want, want}, {{WriterLockContext: ctx}}, {{WriterLockDeadline: deadline}},
	} {
		if _, err := replicatedOpeningOptions(options); !errors.Is(err, ErrReplicatedApplyMismatch) {
			t.Fatalf("invalid policy admitted: %v", err)
		}
	}
	if got, err := replicatedOpeningOptions(nil); err != nil || got != (ReplicatedOpenOptions{}) {
		t.Fatalf("default options: %+v %v", got, err)
	}
}

// Exercise the production catalog->complete-catalog->table path with an
// ordinary physical SQL table, without the Linux-only sealed RF3 allocator.
func TestReplicatedOpeningPolicyReachesSQLTableWithoutReplayRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	session, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, `CREATE TABLE docs (PRIMARY KEY (id))`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"kept","value":9}`)}); err != nil {
		t.Fatal(err)
	}
	dbCore, _ := db.StoreOps()
	th, _ := dbCore.LookupTableHost("docs")
	collectionPath := dbCore.TablePathForMeta(th.Meta())
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := os.OpenFile(collectionPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	defer unix.Flock(int(owner.Fd()), unix.LOCK_UN)
	if core, err := sqldriver.Open(path); !errors.Is(err, storeio.ErrWriterLocked) {
		if core != nil {
			_ = core.Close()
		}
		t.Fatalf("default SQL open must remain immediate: %v", err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	deadline := time.Now().Add(time.Second)
	policy := sqldriver.OpenPolicy{
		OpenOptions:        ReplicatedOpenOptions{WriterLockContext: ctx, WriterLockDeadline: deadline},
		WriterLockContext:  ctx,
		WriterLockDeadline: deadline,
		Mode:               sqldriver.ShardStoreOpenGeneric,
	}
	type result struct {
		core sqldriver.DriverStoreOps
		err  error
	}
	done := make(chan result, 1)
	go func() { core, err := sqldriver.OpenWithPolicySpec(path, nil, policy); done <- result{core, err} }()
	select {
	case got := <-done:
		if got.core != nil {
			_ = got.core.Close()
		}
		t.Fatalf("catalog opener did not wait at table lock: %v", got.err)
	case <-time.After(15 * time.Millisecond):
	}
	cause := errors.New("startup interrupted while acquiring table")
	cancel(cause)
	got := <-done
	if got.core != nil || !errors.Is(got.err, cause) {
		t.Fatalf("canceled SQL open: %+v", got)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("canceled open changed catalog: %v", err)
	}
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	// Expired contention budget must not become a two-second recovery deadline.
	expired := time.Now().Add(-time.Second)
	policy.OpenOptions = ReplicatedOpenOptions{WriterLockContext: context.Background(), WriterLockDeadline: expired}
	policy.WriterLockContext = context.Background()
	policy.WriterLockDeadline = expired
	core, err := sqldriver.OpenWithPolicySpec(path, nil, policy)
	if err != nil {
		t.Fatalf("uncontended recovery after wait budget: %v", err)
	}
	if err := core.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	read, err := reopened.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	selectKept := runtimePrepare(t, read, `SELECT value FROM docs WHERE id = ?`)
	defer selectKept.Close()
	cursor, err := selectKept.Query(context.Background(), []any{"kept"})
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() {
		_ = cursor.Close()
		t.Fatal("acknowledged row disappeared during canceled startup")
	}
	if value, ok := cursor.Cell(0).Int64(); !ok || value != 9 {
		_ = cursor.Close()
		t.Fatalf("recovered value=%d present=%v", value, ok)
	}
	if cursor.Next() {
		_ = cursor.Close()
		t.Fatal("duplicate recovered row")
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(read, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"after","value":10}`)}); err != nil {
		t.Fatalf("canceled startup poisoned subsequent recovery: %v", err)
	}
}
