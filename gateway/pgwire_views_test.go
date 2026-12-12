package gateway

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestDistributedViewsCreateListExpandDrop(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}, nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer session.Close()

	// CREATE VIEW
	createStmt, err := session.Prepare(context.Background(), `CREATE VIEW recent_msgs (msg_id) AS SELECT id FROM messages`)
	if err != nil {
		t.Fatalf("Prepare CREATE VIEW: %v", err)
	}
	if _, err := createStmt.Exec(context.Background(), nil); err != nil {
		t.Fatalf("Exec CREATE VIEW: %v", err)
	}
	_ = createStmt.Close()

	// Views() exposes the new view
	views, err := session.(*postgresSession).Views(context.Background())
	if err != nil {
		t.Fatalf("Views: %v", err)
	}
	if len(views) != 1 || views[0].Name != "recent_msgs" {
		t.Fatalf("Views = %+v, want [recent_msgs]", views)
	}

	// SELECT against the view prepares cleanly via CTE expansion
	selStmt, err := session.Prepare(context.Background(), `SELECT msg_id FROM recent_msgs`)
	if err != nil {
		t.Fatalf("Prepare SELECT from view: %v", err)
	}
	_ = selStmt.Close()

	// DROP VIEW
	dropStmt, err := session.Prepare(context.Background(), `DROP VIEW recent_msgs RESTRICT`)
	if err != nil {
		t.Fatalf("Prepare DROP VIEW: %v", err)
	}
	if _, err := dropStmt.Exec(context.Background(), nil); err != nil {
		t.Fatalf("Exec DROP VIEW: %v", err)
	}
	_ = dropStmt.Close()

	views, err = session.(*postgresSession).Views(context.Background())
	if err != nil || len(views) != 0 {
		t.Fatalf("Views after drop = %+v, err=%v; want empty", views, err)
	}
}

func TestFileViewStoreFsyncDirFailurePermissionsAndCleanup(t *testing.T) {
	dir := t.TempDir()
	viewPath := filepath.Join(dir, "fault.views")
	setFsyncErr, syncCalls := installFsyncDirInjector(t, dir)

	store, err := NewFileViewStore(viewPath)
	if err != nil {
		t.Fatalf("NewFileViewStore: %v", err)
	}

	initial := []driver.ViewInfo{
		{Name: "v_initial", Query: "SELECT id FROM users", Columns: []string{"id"}},
	}
	if err := store.Save(context.Background(), initial); err != nil {
		t.Fatalf("Save initial: %v", err)
	}
	assertStoreFileMode0600(t, viewPath)
	assertNoLeftoverTempFiles(t, dir, ".views-")
	if syncCalls.Load() != 1 {
		t.Fatalf("fsyncDirHook calls = %d, want 1", syncCalls.Load())
	}

	// Inject ENOSPC on directory fsync -> FileViewStore.Save and registry createView MUST fail.
	errENOSPC := errors.New("injected ENOSPC on view dir fsync")
	setFsyncErr(errENOSPC)
	saveErr := store.Save(context.Background(), append(initial, driver.ViewInfo{
		Name:  "v_second",
		Query: "SELECT 1",
	}))
	if !errors.Is(saveErr, errENOSPC) || !errors.Is(saveErr, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("Save with fsyncDir ENOSPC = %v, want ErrCommitOutcomeUnknown wrapping ENOSPC", saveErr)
	}
	assertNoLeftoverTempFiles(t, dir, ".views-")

	// Verify distributedViewRegistry rolls back in-memory state and preserves generation on Save failure.
	reg := newDistributedViewRegistry(store)
	genBefore := reg.currentGeneration()
	createErr := reg.createView(&sqlast.CreateViewStmt{
		Name:     "v_failed",
		QuerySQL: "SELECT 1",
	}, "CREATE VIEW v_failed AS SELECT 1", nil)
	if !errors.Is(createErr, errENOSPC) || !errors.Is(createErr, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("createView on fsyncDir ENOSPC = %v, want ErrCommitOutcomeUnknown wrapping ENOSPC", createErr)
	}
	if reg.currentGeneration() != genBefore {
		t.Fatalf("view registry generation advanced on fsyncDir failure: got %d, want %d", reg.currentGeneration(), genBefore)
	}
	if reg.hasRelation("v_failed") {
		t.Fatal("failed createView leaked into in-memory view registry")
	}

	// Concurrent Save/Load under -race while toggling directory sync errors.
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 10 {
				if id == 0 && i == 5 {
					setFsyncErr(nil)
				}
				if sErr := store.Save(context.Background(), initial); sErr != nil && !errors.Is(sErr, errENOSPC) {
					errCh <- fmt.Errorf("unexpected Save err: %w", sErr)
					return
				}
				if _, lErr := store.Load(context.Background()); lErr != nil {
					errCh <- fmt.Errorf("unexpected Load err: %w", lErr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Clean recovery after fsyncDir succeeds.
	setFsyncErr(nil)
	if err := reg.createView(&sqlast.CreateViewStmt{
		Name:     "v_recovered",
		QuerySQL: "SELECT 1",
	}, "CREATE VIEW v_recovered AS SELECT 1", nil); err != nil {
		t.Fatalf("createView after recovery: %v", err)
	}
	assertStoreFileMode0600(t, viewPath)
	assertNoLeftoverTempFiles(t, dir, ".views-")
	loaded, err := store.Load(context.Background())
	if err != nil || len(loaded) != 1 || loaded[0].Name != "v_recovered" {
		t.Fatalf("Load after recovery = (%+v, %v), want [v_recovered]", loaded, err)
	}

	// Pre-rename failure (target path blocked by directory) cleans up temp file cleanly.
	blockedDir := t.TempDir()
	blockedPath := filepath.Join(blockedDir, "blocked.views")
	blockedStore, err := NewFileViewStore(blockedPath)
	if err != nil {
		t.Fatalf("NewFileViewStore blocked: %v", err)
	}
	if err := os.Mkdir(blockedPath, 0o700); err != nil {
		t.Fatalf("Mkdir blocking target: %v", err)
	}
	renameErr := blockedStore.Save(context.Background(), initial)
	if renameErr == nil {
		t.Fatal("expected Save error when target path is a directory")
	}
	if errors.Is(renameErr, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("pre-rename Save error must not wrap ErrCommitOutcomeUnknown: %v", renameErr)
	}
	assertNoLeftoverTempFiles(t, blockedDir, ".views-")
}
