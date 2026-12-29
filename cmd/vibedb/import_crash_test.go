//go:build !norepl

package main

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pgdump"
	"github.com/thesyncim/vibedb/internal/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// The helper modes below run in a child process that the tests kill with
// SIGKILL (os.Process.Kill), so no deferred cleanup or Close runs there.
const (
	bulkCrashHelperEnv  = "VIBEDB_BULK_CRASH_HELPER"
	bulkCrashHelperPath = "VIBEDB_BULK_CRASH_DB"
)

const bulkCrashSchema = `CREATE TABLE public.docs (
    id bigint NOT NULL,
    title text NOT NULL,
    body text NOT NULL
);
ALTER TABLE ONLY public.docs ADD CONSTRAINT docs_pkey PRIMARY KEY (id);
COPY public.docs (id, title, body) FROM stdin;
`

// bulkCrashBody is a deterministic 20 KB body of pseudo-random letters, large
// enough to be stored out of line and to fill the page cache in a few
// thousand rows, so checkpoints write table pages before the kill.
func bulkCrashBody(id int) string {
	var b strings.Builder
	b.Grow(20 << 10)
	x := uint64(id+1) * 0x9e3779b97f4a7c15
	for range 20 << 10 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b.WriteByte(byte('a' + x%26))
	}
	return b.String()
}

func bulkCrashRow(id int) string {
	return fmt.Sprintf("%d\tdoc %d\t%s\n", id, id, bulkCrashBody(id))
}

// TestBulkImportCrashHelper is the child process body. It does nothing unless
// a crash test started it.
func TestBulkImportCrashHelper(t *testing.T) {
	path := os.Getenv(bulkCrashHelperPath)
	switch os.Getenv(bulkCrashHelperEnv) {
	case "":
		t.Skip("child process of the bulk crash tests")
	case "import":
		// Reads the dump from the parent's pipe, which never ends it.
		os.Exit(runImportIO([]string{
			"--db", path, "--bulk", "--progress", "--progress-interval", "20ms", "-",
		}, os.Stdin, os.Stdout, os.Stderr))
	case "insert-after-end":
		db, err := sql.Open("vibedb", path)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		var dump strings.Builder
		dump.WriteString(bulkCrashSchema)
		for id := 1; id <= 1500; id++ {
			dump.WriteString(bulkCrashRow(id))
		}
		dump.WriteString("\\.\n")
		if _, err := pgdump.Import(
			context.Background(), db, strings.NewReader(dump.String()), pgdump.WithBulk(true),
		); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		if _, err := db.Exec(`INSERT INTO docs (id, title, body) VALUES (1501, 'after', 'written after the bulk load')`); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		fmt.Println("ready")
		select {}
	}
}

func startBulkCrashHelper(t *testing.T, mode, path string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestBulkImportCrashHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(), bulkCrashHelperEnv+"="+mode, bulkCrashHelperPath+"="+path)
	return cmd
}

// TestBulkImportKilledMidCopyIsRefused kills a --bulk import with SIGKILL in
// the middle of a COPY block, after checkpoints have written table pages, and
// reopens the database: it is refused as interrupted, never opened partial,
// and a second --bulk import into it is refused the same way.
func TestBulkImportKilledMidCopyIsRefused(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a child process")
	}
	path := filepath.Join(t.TempDir(), "killed.vdb")
	cmd := startBulkCrashHelper(t, "import", path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	killed := false
	defer func() {
		if !killed {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	// The writer feeds rows until the pipe breaks, which happens at the kill.
	go func() {
		w := bufio.NewWriterSize(stdin, 1<<20)
		if _, err := w.WriteString(bulkCrashSchema); err != nil {
			return
		}
		for id := 1; ; id++ {
			if _, err := w.WriteString(bulkCrashRow(id)); err != nil {
				return
			}
		}
	}()
	progress := regexp.MustCompile(`table=\S*docs rows=(\d+)`)
	const killAfterRows = 3000
	lines := bufio.NewScanner(stderr)
	deadline := time.Now().Add(5 * time.Minute)
	reached := false
	for !reached && lines.Scan() {
		if m := progress.FindStringSubmatch(lines.Text()); m != nil {
			if n, _ := strconv.Atoi(m[1]); n >= killAfterRows {
				reached = true
			}
		}
		if time.Now().After(deadline) {
			break
		}
	}
	if !reached {
		t.Fatalf("import never reported %d committed rows (scan err %v)", killAfterRows, lines.Err())
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	killed = true
	_ = cmd.Wait()
	go func() { _, _ = io.Copy(io.Discard, stderr) }()

	if _, err := os.Stat(path + ".bulkload"); err != nil {
		t.Fatalf("bulk marker after the kill: %v", err)
	}
	if db, err := sql.Open("vibedb", path); !errors.Is(err, sqldriver.ErrBulkLoadIncomplete) {
		if err == nil {
			_ = db.Close()
		}
		t.Fatalf("open after a killed bulk load: err=%v, want ErrBulkLoadIncomplete", err)
	}
	var out, errBuf strings.Builder
	code := runImportIO([]string{"--db", path, "--bulk", "-"},
		strings.NewReader(bulkCrashSchema+"\\.\n"), &out, &errBuf)
	if code == 0 || !strings.Contains(errBuf.String(), "interrupted bulk load") {
		t.Fatalf("second --bulk import into the killed database: exit=%d stderr=%s", code, errBuf.String())
	}
}

// TestBulkImportThenInsertSurvivesKill ends a bulk load, writes one ordinary
// row on the same connection pool, and kills the process before any Close.
// The reopened database holds every bulk row and the later row: the bulk
// rows were folded into a fenced root before the later row's recovery record
// was written.
func TestBulkImportThenInsertSurvivesKill(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a child process")
	}
	path := filepath.Join(t.TempDir(), "after.vdb")
	cmd := startBulkCrashHelper(t, "insert-after-end", path)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var childErr strings.Builder
	cmd.Stderr = &childErr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan bool, 1)
	go func() {
		lines := bufio.NewScanner(stdout)
		for lines.Scan() {
			if lines.Text() == "ready" {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			_ = cmd.Wait()
			t.Fatalf("helper exited before the insert: %s", childErr.String())
		}
	case <-time.After(5 * time.Minute):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("helper did not finish the bulk load and insert")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	if _, err := os.Stat(path + ".bulkload"); !os.IsNotExist(err) {
		t.Fatalf("bulk marker after a completed load: %v", err)
	}
	// Linux can retain a registered io_uring file (and its flock) past
	// waitpid. Wait for the table lease before attempting recovery once.
	// Opening the database itself must still fail immediately on contention.
	tables, err := filepath.Glob(path + ".tables/*.vjc")
	if err != nil || len(tables) != 1 {
		t.Fatalf("expected one imported table file, got %v: %v", tables, err)
	}
	table, err := os.OpenFile(tables[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := storeio.LockWriterUntil(table, t.Context(), time.Now().Add(2*time.Second)); err != nil {
		_ = table.Close()
		t.Fatalf("table writer lease after kill: %v", err)
	}
	if err := errors.Join(storeio.UnlockWriter(table), table.Close()); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&n); err != nil || n != 1501 {
		t.Fatalf("count=%d err=%v, want 1501", n, err)
	}
	var title string
	if err := db.QueryRow(`SELECT title FROM docs WHERE id = 1501`).Scan(&title); err != nil || title != "after" {
		t.Fatalf("row written after the load: title=%q err=%v", title, err)
	}
	for _, id := range []int{1, 750, 1500} {
		var body string
		if err := db.QueryRow(`SELECT body FROM docs WHERE id = ?`, id).Scan(&body); err != nil || body != bulkCrashBody(id) {
			t.Fatalf("bulk row %d after the kill: err=%v intact=%v", id, err, body == bulkCrashBody(id))
		}
	}
}
