package pgcompare

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// ErrPostgresNotFound is returned when initdb or postgres is unavailable.
var ErrPostgresNotFound = errors.New("pgcompare: initdb/postgres not found in PATH")

// ServerProcess tracks an isolated child database server process.
type ServerProcess struct {
	Name       string
	Addr       string
	UnixSocket string
	DataDir    string
	Database   string
	User       string
	sockDir    string
	cleanupDir bool
	cmd        *exec.Cmd
	peakRSSKB  atomic.Int64
	stopPoll   chan struct{}
	pollDone   chan struct{}
	stopped    bool
}

// FindPostgresBinaries resolves initdb and postgres from PATH (falling back
// to standard Homebrew paths on macOS).
func FindPostgresBinaries() (initdbPath, postgresPath string, err error) {
	initdbPath, err1 := exec.LookPath("initdb")
	postgresPath, err2 := exec.LookPath("postgres")
	if err1 == nil && err2 == nil {
		return initdbPath, postgresPath, nil
	}
	candidates := []string{
		"/opt/homebrew/bin",
		"/usr/local/bin",
	}
	// Debian and Ubuntu keep every major version outside PATH.
	debian, _ := filepath.Glob("/usr/lib/postgresql/*/bin")
	slices.Reverse(debian)
	candidates = append(candidates, debian...)
	for _, dir := range candidates {
		ip := filepath.Join(dir, "initdb")
		pp := filepath.Join(dir, "postgres")
		if _, e1 := os.Stat(ip); e1 == nil {
			if _, e2 := os.Stat(pp); e2 == nil {
				return ip, pp, nil
			}
		}
	}
	return "", "", ErrPostgresNotFound
}

func freeLoopbackAddr() (string, int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", 0, err
	}
	addr := ln.Addr().(*net.TCPAddr)
	port := addr.Port
	_ = ln.Close()
	return fmt.Sprintf("127.0.0.1:%d", port), port, nil
}

// StartNativePostgres initializes an ephemeral cluster inside baseDir and
// starts postgres on a free loopback port with default wal_sync_method and
// fsync=on, synchronous_commit=on.
func StartNativePostgres(baseDir string) (*ServerProcess, error) {
	return StartNativePostgresWithSync(baseDir, "")
}

// StartNativePostgresWithSync initializes an ephemeral cluster inside baseDir
// and starts postgres on a free loopback port with fsync=on,
// synchronous_commit=on, and an optional wal_sync_method (e.g.
// "fsync_writethrough" on macOS for F_FULLFSYNC durability parity with VibeDB).
func StartNativePostgresWithSync(baseDir, walSyncMethod string) (*ServerProcess, error) {
	initdbPath, postgresPath, err := FindPostgresBinaries()
	if err != nil {
		return nil, err
	}
	subSuffix := ""
	name := "postgres"
	if walSyncMethod != "" {
		subSuffix = "-" + walSyncMethod
		name = "postgres (" + walSyncMethod + ")"
	}
	dataDir := filepath.Join(baseDir, "pgdata"+subSuffix)

	var initOut bytes.Buffer
	initCmd := exec.Command(initdbPath,
		"-D", dataDir,
		"-U", "postgres",
		"--auth=trust",
		"--encoding=UTF8",
		"--locale=C",
		"--no-sync",
	)
	initCmd.Stdout = &initOut
	initCmd.Stderr = &initOut
	if err := initCmd.Run(); err != nil {
		return nil, fmt.Errorf("initdb failed: %w\n%s", err, initOut.String())
	}

	addr, port, err := freeLoopbackAddr()
	if err != nil {
		return nil, err
	}
	pgSockDir := ""
	unixSock := ""
	cleanupSockDir := false
	if runtime.GOOS != "windows" {
		shortName := "ps"
		if walSyncMethod != "" {
			shortName = "psw"
		}
		pgSockDir = filepath.Join(baseDir, shortName)
		cand := filepath.Join(pgSockDir, fmt.Sprintf(".s.PGSQL.%d", port))
		if len(cand) >= 100 {
			tmpSock, tmpErr := os.MkdirTemp("", "vpgs-")
			if tmpErr == nil {
				pgSockDir = tmpSock
				cleanupSockDir = true
				cand = filepath.Join(pgSockDir, fmt.Sprintf(".s.PGSQL.%d", port))
			}
		}
		if len(cand) < 100 {
			if err := os.MkdirAll(pgSockDir, 0o700); err != nil {
				return nil, err
			}
			unixSock = cand
		} else {
			if cleanupSockDir {
				_ = os.RemoveAll(pgSockDir)
			}
			pgSockDir = ""
			cleanupSockDir = false
		}
	}
	args := []string{
		"-D", dataDir,
		"-h", "127.0.0.1",
		"-p", strconv.Itoa(port),
		"-k", pgSockDir,
		"-c", "fsync=on",
		"-c", "synchronous_commit=on",
		"-c", "max_connections=16",
		"-c", "shared_buffers=128MB",
		"-c", "work_mem=16MB",
		"-c", "logging_collector=off",
	}
	if walSyncMethod != "" {
		args = append(args, "-c", "wal_sync_method="+walSyncMethod)
	}
	var pgLog bytes.Buffer
	cmd := exec.Command(postgresPath, args...)
	cmd.Stdout = &pgLog
	cmd.Stderr = &pgLog
	if err := cmd.Start(); err != nil {
		if cleanupSockDir {
			_ = os.RemoveAll(pgSockDir)
		}
		return nil, fmt.Errorf("postgres start failed: %v", err)
	}

	sp := &ServerProcess{
		Name:       name,
		Addr:       addr,
		UnixSocket: unixSock,
		DataDir:    dataDir,
		Database:   "postgres",
		User:       "postgres",
		sockDir:    pgSockDir,
		cleanupDir: cleanupSockDir,
		cmd:        cmd,
		stopPoll:   make(chan struct{}),
		pollDone:   make(chan struct{}),
	}
	sp.startRSSPoller()
	if err := waitPGReady(addr, "postgres", "postgres", 15*time.Second); err != nil {
		_ = sp.Stop()
		return nil, fmt.Errorf("postgres failed readiness check: %w\n%s", err, pgLog.String())
	}
	return sp, nil
}

// StartVibeDBServer launches a compiled vibesrv subprocess serving durable
// VibeDB over PGv3 TCP using the PostgreSQL-aligned OS default wal_sync_method.
func StartVibeDBServer(binPath, baseDir string) (*ServerProcess, error) {
	return StartVibeDBServerWithSync(binPath, baseDir, "")
}

// StartVibeDBServerWithSync launches a compiled vibesrv subprocess configured
// with the requested wal_sync_method (auto, fsync, fdatasync, or fsync_writethrough).
func StartVibeDBServerWithSync(binPath, baseDir, walSyncMethod string) (*ServerProcess, error) {
	subSuffix := ""
	name := "vibedb"
	if walSyncMethod != "" && walSyncMethod != "auto" {
		subSuffix = "-" + walSyncMethod
		name = "vibedb (" + walSyncMethod + ")"
	}
	dataDir := filepath.Join(baseDir, "vibedata"+subSuffix)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	addr, _, err := freeLoopbackAddr()
	if err != nil {
		return nil, err
	}
	vibeSockDir := ""
	unixSock := ""
	cleanupSockDir := false
	if runtime.GOOS != "windows" {
		sockFile := "vs.sock"
		if walSyncMethod != "" && walSyncMethod != "auto" {
			sockFile = "vsw.sock"
		}
		cand := filepath.Join(baseDir, sockFile)
		if len(cand) >= 100 {
			tmpSock, tmpErr := os.MkdirTemp("", "vvdb-")
			if tmpErr == nil {
				vibeSockDir = tmpSock
				cleanupSockDir = true
				cand = filepath.Join(vibeSockDir, "v.sock")
			}
		}
		if len(cand) < 100 {
			unixSock = cand
		} else if cleanupSockDir {
			_ = os.RemoveAll(vibeSockDir)
			vibeSockDir = ""
			cleanupSockDir = false
		}
	}
	args := []string{
		"-addr", addr,
		"-dir", dataDir,
	}
	if unixSock != "" {
		args = append(args, "-unix-sock", unixSock)
	}
	if walSyncMethod != "" {
		args = append(args, "-wal-sync-method", walSyncMethod)
	}
	var srvLog bytes.Buffer
	cmd := exec.Command(binPath, args...)
	cmd.Stdout = &srvLog
	cmd.Stderr = &srvLog
	if err := cmd.Start(); err != nil {
		if cleanupSockDir {
			_ = os.RemoveAll(vibeSockDir)
		}
		return nil, fmt.Errorf("vibesrv start failed: %w", err)
	}

	sp := &ServerProcess{
		Name:       name,
		Addr:       addr,
		UnixSocket: unixSock,
		DataDir:    dataDir,
		Database:   "bench",
		User:       "postgres",
		sockDir:    vibeSockDir,
		cleanupDir: cleanupSockDir,
		cmd:        cmd,
		stopPoll:   make(chan struct{}),
		pollDone:   make(chan struct{}),
	}
	sp.startRSSPoller()
	if err := waitPGReady(addr, "postgres", "bench", 15*time.Second); err != nil {
		_ = sp.Stop()
		return nil, fmt.Errorf("vibesrv failed readiness check: %w\n%s", err, srvLog.String())
	}
	return sp, nil
}

func waitPGReady(addr, user, db string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		c, err := DialPG(addr, user, db, 500*time.Millisecond)
		if err == nil {
			_, err = c.ExecSimple("SELECT 1")
			_ = c.Close()
			if err == nil {
				return nil
			}
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	return lastErr
}

func (sp *ServerProcess) startRSSPoller() {
	go func() {
		defer close(sp.pollDone)
		sp.sampleRSS()
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-sp.stopPoll:
				sp.sampleRSS()
				return
			case <-t.C:
				sp.sampleRSS()
			}
		}
	}()
}

func (sp *ServerProcess) sampleRSS() {
	if sp.cmd == nil || sp.cmd.Process == nil {
		return
	}
	kb := readProcessRSSKB(sp.cmd.Process.Pid)
	for {
		cur := sp.peakRSSKB.Load()
		if kb <= cur || sp.peakRSSKB.CompareAndSwap(cur, kb) {
			return
		}
	}
}

// PeakRSSKB returns the highest observed resident set size in KiB.
func (sp *ServerProcess) PeakRSSKB() int64 {
	return sp.peakRSSKB.Load()
}

// Stop sends SIGTERM, waits cleanly (fallback SIGKILL), and merges OS MaxRSS.
func (sp *ServerProcess) Stop() error {
	if sp == nil || sp.stopped {
		return nil
	}
	sp.stopped = true
	close(sp.stopPoll)
	<-sp.pollDone
	if sp.cmd == nil || sp.cmd.Process == nil {
		return nil
	}
	_ = sp.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- sp.cmd.Wait() }()
	var waitErr error
	select {
	case waitErr = <-done:
	case <-time.After(8 * time.Second):
		_ = sp.cmd.Process.Kill()
		waitErr = <-done
	}
	if maxKB := rusageMaxRSSKB(sp.cmd.ProcessState); maxKB > sp.peakRSSKB.Load() {
		sp.peakRSSKB.Store(maxKB)
	}
	if sp.cleanupDir && sp.sockDir != "" {
		_ = os.RemoveAll(sp.sockDir)
	}
	return waitErr
}

func readProcessRSSKB(pid int) int64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// DirSizeKB returns the disk usage of dir reported by `du -sk`.
func DirSizeKB(dir string) (int64, error) {
	out, err := exec.Command("du", "-sk", dir).Output()
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return 0, fmt.Errorf("unexpected du output: %q", string(out))
	}
	return strconv.ParseInt(fields[0], 10, 64)
}

// BuildVibeServerBinary builds bench/pgcompare/cmd/vibesrv into outPath using
// opt-out tags for the standalone SQL comparison binary. Default builds
// (`go build ./...`) remain full-featured with WASM UDFs, ColBERT,
// replication, and optional extensions enabled.
func BuildVibeServerBinary(repoRoot, outPath string) error {
	cmd := exec.Command("go", "build", "-tags", "nowasm,nocolbert,norepl,nograph,noext", "-o", outPath, "./bench/pgcompare/cmd/vibesrv")
	cmd.Dir = repoRoot
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("build vibesrv: %w\n%s", err, out.String())
	}
	return nil
}
