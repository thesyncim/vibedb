package crashchaos

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Config controls the black-box SIGKILL crash-chaos harness.
type Config struct {
	Cycles          int
	NumAccounts     int
	InitialBalance  int64
	DocWorkers      int
	ColWorkers      int
	CrossWorkers    int
	WideWorkers     int
	WideBatchRows   int
	DisableWideSeal bool
	MinRunWindow    time.Duration
	MaxRunWindow    time.Duration
	QueryTimeout    time.Duration
	StartupTimeout  time.Duration
	Seed            int64
	Logf            func(format string, args ...any)
}

func (c *Config) normalize() {
	if c.Cycles <= 0 {
		c.Cycles = 30
	}
	if c.NumAccounts <= 0 {
		c.NumAccounts = 16
	}
	if c.InitialBalance <= 0 {
		c.InitialBalance = 10000
	}
	if c.DocWorkers <= 0 {
		c.DocWorkers = 2
	}
	if c.ColWorkers <= 0 {
		c.ColWorkers = 2
	}
	if c.CrossWorkers <= 0 {
		c.CrossWorkers = 1
	}
	if c.WideWorkers <= 0 {
		c.WideWorkers = 1
	}
	if c.WideBatchRows <= 0 {
		c.WideBatchRows = 48
	}
	if c.MinRunWindow <= 0 {
		c.MinRunWindow = 180 * time.Millisecond
	}
	if c.MaxRunWindow < c.MinRunWindow {
		c.MaxRunWindow = 500 * time.Millisecond
	}
	if c.QueryTimeout <= 0 {
		c.QueryTimeout = 10 * time.Second
	}
	if c.StartupTimeout <= 0 {
		c.StartupTimeout = 30 * time.Second
	}
	if c.Seed == 0 {
		c.Seed = 0xC4A54C4A05
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

// Report summarizes an entire SIGKILL crash-chaos run.
type Report struct {
	CyclesCompleted       int
	CyclesKilled          int
	CleanRestarts         int
	ServerLogAlerts       []string
	AckedTransfersDoc     int
	AckedTransfersCol     int
	AckedTransfersCross   int
	AckedEphemeralIns     int
	AckedEphemeralDel     int
	AckedWideBatchIns     int
	AckedWideRowUpd       int
	AckedWideRowDel       int
	TotalAckedTxns        int
	SealCount             int
	AnalyzeCount          int
	AmbiguousCommits      int
	AbortedRetries        int
	LostCommits           int
	TornWrites            int
	ParityMismatches      int
	DocLedgerRowsFinal    int
	ColLedgerRowsFinal    int
	WideRowsFinal         int
	DocBalanceSumFinal    int64
	ColBalanceSumFinal    int64
	ExpectedTotalBalance  int64
}

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type serverProc struct {
	cmd    *exec.Cmd
	addr   string
	output *syncBuf
	waitCh chan error
}

func buildServerBinary(ctx context.Context, outDir string) (string, error) {
	binPath := filepath.Join(outDir, "vibedb-pgtest-server")
	cmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "../cmd/vibedb-pgtest-server")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("build vibedb-pgtest-server: %w\n%s", err, out.String())
	}
	return binPath, nil
}

func startServer(ctx context.Context, binPath, catalogPath, readyFile string, startupTimeout time.Duration) (*serverProc, error) {
	_ = os.Remove(readyFile)
	outBuf := &syncBuf{}
	cmd := exec.Command(binPath,
		"-listen", "127.0.0.1:0",
		"-catalog", catalogPath,
		"-ready-file", readyFile,
	)
	cmd.Stdout = outBuf
	cmd.Stderr = outBuf
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start server: %w", err)
	}
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	deadline := time.Now().Add(startupTimeout)
	for {
		if b, err := os.ReadFile(readyFile); err == nil {
			addr := strings.TrimSpace(string(b))
			if addr != "" {
				return &serverProc{cmd: cmd, addr: addr, output: outBuf, waitCh: waitCh}, nil
			}
		}
		select {
		case err := <-waitCh:
			return nil, fmt.Errorf("server exited before ready: %v\nlog:\n%s", err, outBuf.String())
		case <-ctx.Done():
			_ = cmd.Process.Signal(syscall.SIGKILL)
			<-waitCh
			return nil, fmt.Errorf("context done waiting for server ready: %w\nlog:\n%s", ctx.Err(), outBuf.String())
		default:
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Signal(syscall.SIGKILL)
			<-waitCh
			return nil, fmt.Errorf("timed out after %s waiting for server ready\nlog:\n%s", startupTimeout, outBuf.String())
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (s *serverProc) killSIGKILL() error {
	if s.cmd == nil || s.cmd.Process == nil {
		return nil
	}
	_ = s.cmd.Process.Signal(syscall.SIGKILL)
	<-s.waitCh
	return nil
}

func (s *serverProc) stopGraceful() error {
	if s.cmd == nil || s.cmd.Process == nil {
		return nil
	}
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-s.waitCh:
		return err
	case <-time.After(10 * time.Second):
		_ = s.cmd.Process.Signal(syscall.SIGKILL)
		<-s.waitCh
		return fmt.Errorf("graceful stop timed out; killed")
	}
}

var suspiciousLogPatterns = []string{
	"panic:",
	"fatal error:",
	"runtime error:",
	"DATA RACE",
	"corrupt",
	"checksum mismatch",
	"CRC mismatch",
	"invalid page",
	"bad magic",
}

func scanLogAlerts(logText string) []string {
	var alerts []string
	for _, line := range strings.Split(logText, "\n") {
		low := strings.ToLower(line)
		for _, pat := range suspiciousLogPatterns {
			if strings.Contains(low, strings.ToLower(pat)) {
				alerts = append(alerts, strings.TrimSpace(line))
				break
			}
		}
	}
	return alerts
}

// Run executes the full black-box SIGKILL crash-chaos experiment inside workDir.
func Run(ctx context.Context, workDir string, cfg Config) (Report, error) {
	cfg.normalize()
	var rep Report
	rep.ExpectedTotalBalance = 2 * int64(cfg.NumAccounts) * cfg.InitialBalance

	binDir := filepath.Join(workDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return rep, err
	}
	binPath, err := buildServerBinary(ctx, binDir)
	if err != nil {
		return rep, err
	}

	catalogPath := filepath.Join(workDir, "chaos.vdb")
	readyFile := filepath.Join(workDir, "ready.addr")
	witnessPath := filepath.Join(workDir, "witness.jsonl")

	witness, err := OpenWitness(witnessPath)
	if err != nil {
		return rep, err
	}
	defer witness.Close()

	// Initial bootstrap server: create schema and seed accounts.
	srv, err := startServer(ctx, binPath, catalogPath, readyFile, cfg.StartupTimeout)
	if err != nil {
		return rep, err
	}
	if err := initSchema(ctx, srv.addr, cfg); err != nil {
		_ = srv.killSIGKILL()
		return rep, fmt.Errorf("init schema: %w\nserver log:\n%s", err, srv.output.String())
	}
	// Verify baseline before any crash!
	if err := verifyAll(ctx, srv.addr, cfg, witness.Snapshot(), &rep); err != nil {
		_ = srv.killSIGKILL()
		return rep, fmt.Errorf("baseline verify: %w\nserver log:\n%s", err, srv.output.String())
	}
	if err := srv.stopGraceful(); err != nil {
		return rep, fmt.Errorf("stop bootstrap server: %w", err)
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	var (
		nextTxnID atomic.Int64
		nextEphID atomic.Int64
		nextWide  atomic.Int64
		ambigCnt  atomic.Int64
		retryCnt  atomic.Int64
		sealCnt   atomic.Int64
		anlyzCnt  atomic.Int64
		ackedThis atomic.Int64
	)
	nextTxnID.Store(1)
	nextEphID.Store(1)
	nextWide.Store(1)

	for cycle := 1; cycle <= cfg.Cycles; cycle++ {
		// Launch server against the SAME persistent catalog file.
		srv, err := startServer(ctx, binPath, catalogPath, readyFile, cfg.StartupTimeout)
		if err != nil {
			return rep, fmt.Errorf("cycle %d restart failed: %w", cycle, err)
		}
		rep.CleanRestarts++

		if alerts := scanLogAlerts(srv.output.String()); len(alerts) > 0 {
			rep.ServerLogAlerts = append(rep.ServerLogAlerts, alerts...)
			_ = srv.killSIGKILL()
			return rep, fmt.Errorf("cycle %d startup log alerts: %v", cycle, alerts)
		}

		// Verify state immediately after restart (before sending any new writes!).
		if err := verifyAll(ctx, srv.addr, cfg, witness.Snapshot(), &rep); err != nil {
			_ = srv.killSIGKILL()
			return rep, fmt.Errorf("cycle %d post-restart verify failed: %w\nserver log:\n%s", cycle, err, srv.output.String())
		}

		// Run concurrent PG-wire workers until SIGKILL!
		ackedThis.Store(0)
		cycleCtx, cancelCycle := context.WithCancel(ctx)
		var wg sync.WaitGroup
		var workerFatalMu sync.Mutex
		var workerFatal error
		setFatal := func(err error) {
			if err == nil {
				return
			}
			workerFatalMu.Lock()
			if workerFatal == nil {
				workerFatal = err
			}
			workerFatalMu.Unlock()
		}

		workerID := 0
		spawn := func(fn func(worker int)) {
			workerID++
			id := workerID
			wg.Add(1)
			go func() {
				defer wg.Done()
				fn(id)
			}()
		}

		for range cfg.DocWorkers {
			wSeed := rng.Int63()
			spawn(func(id int) {
				runTransferWorker(cycleCtx, srv.addr, cfg, cycle, id, StorageDoc, wSeed, witness, &nextTxnID, &nextEphID, &ackedThis, &ambigCnt, &retryCnt, setFatal)
			})
		}
		for range cfg.ColWorkers {
			wSeed := rng.Int63()
			spawn(func(id int) {
				runTransferWorker(cycleCtx, srv.addr, cfg, cycle, id, StorageCol, wSeed, witness, &nextTxnID, &nextEphID, &ackedThis, &ambigCnt, &retryCnt, setFatal)
			})
		}
		for range cfg.CrossWorkers {
			wSeed := rng.Int63()
			spawn(func(id int) {
				runTransferWorker(cycleCtx, srv.addr, cfg, cycle, id, StorageCross, wSeed, witness, &nextTxnID, &nextEphID, &ackedThis, &ambigCnt, &retryCnt, setFatal)
			})
		}
		for range cfg.WideWorkers {
			wSeed := rng.Int63()
			spawn(func(id int) {
				runWideColumnarWorker(cycleCtx, srv.addr, cfg, cycle, id, wSeed, witness, &nextTxnID, &nextWide, &ackedThis, &ambigCnt, &retryCnt, &sealCnt, &anlyzCnt, setFatal)
			})
		}

		// Wait a randomized chaos window, ensuring workers have time to get
		// commits in flight (and some acked) before SIGKILL hits mid-flight.
		winSpan := cfg.MaxRunWindow - cfg.MinRunWindow
		waitDur := cfg.MinRunWindow
		if winSpan > 0 {
			waitDur += time.Duration(rng.Int63n(int64(winSpan)))
		}
		deadline := time.Now().Add(waitDur)
		for time.Now().Before(deadline) {
			if ctx.Err() != nil {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		// Give a brief grace window if zero txns acked yet (except every 5th
		// cycle where we allow immediate mid-flight SIGKILL even with 0 acks).
		if cycle%5 != 0 {
			grace := time.Now().Add(2 * time.Second)
			for ackedThis.Load() < 2 && time.Now().Before(grace) && ctx.Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
		}

		// Mid-flight hard crash: SIGKILL (kill -9)!
		_ = srv.killSIGKILL()
		rep.CyclesKilled++
		cancelCycle()
		wg.Wait()

		if alerts := scanLogAlerts(srv.output.String()); len(alerts) > 0 {
			rep.ServerLogAlerts = append(rep.ServerLogAlerts, alerts...)
			return rep, fmt.Errorf("cycle %d runtime log alerts: %v\nlog:\n%s", cycle, alerts, srv.output.String())
		}
		if workerFatal != nil {
			return rep, fmt.Errorf("cycle %d worker fatal: %w", cycle, workerFatal)
		}

		rep.CyclesCompleted = cycle
		cfg.Logf("cycle %2d/%d killed (cycle_acked=%d total_witness=%d seals=%d analyzes=%d ambig=%d)",
			cycle, cfg.Cycles, ackedThis.Load(), len(witness.Snapshot()), sealCnt.Load(), anlyzCnt.Load(), ambigCnt.Load())
	}

	// Final post-all-crashes restart & full verification!
	srv, err = startServer(ctx, binPath, catalogPath, readyFile, cfg.StartupTimeout)
	if err != nil {
		return rep, fmt.Errorf("final restart failed: %w", err)
	}
	rep.CleanRestarts++
	if alerts := scanLogAlerts(srv.output.String()); len(alerts) > 0 {
		rep.ServerLogAlerts = append(rep.ServerLogAlerts, alerts...)
		_ = srv.killSIGKILL()
		return rep, fmt.Errorf("final restart log alerts: %v", alerts)
	}
	if err := verifyAll(ctx, srv.addr, cfg, witness.Snapshot(), &rep); err != nil {
		_ = srv.killSIGKILL()
		return rep, fmt.Errorf("final verify failed: %w\nserver log:\n%s", err, srv.output.String())
	}
	if err := srv.stopGraceful(); err != nil {
		return rep, fmt.Errorf("final stop failed: %w", err)
	}

	rep.AmbiguousCommits = int(ambigCnt.Load())
	rep.AbortedRetries = int(retryCnt.Load())
	rep.SealCount = int(sealCnt.Load())
	rep.AnalyzeCount = int(anlyzCnt.Load())
	return rep, nil
}

func execMustOK(ctx context.Context, wc *wireConn, timeout time.Duration, sql string) (queryResult, error) {
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := wc.exec(qctx, sql)
	if err != nil {
		return res, fmt.Errorf("exec %q: %w", truncateSQL(sql), err)
	}
	if res.Err != nil {
		return res, fmt.Errorf("SQL error on %q: %w", truncateSQL(sql), res.Err)
	}
	return res, nil
}

func truncateSQL(s string) string {
	if len(s) <= 160 {
		return s
	}
	return s[:160] + "..."
}

func initSchema(ctx context.Context, addr string, cfg Config) error {
	wc, err := dialWire(ctx, addr, "regress", "postgres", "crashchaos-init")
	if err != nil {
		return err
	}
	defer wc.close()

	stmts := []string{
		`CREATE TABLE doc_accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, version BIGINT NOT NULL, updated_by TEXT NOT NULL)`,
		`CREATE TABLE doc_ledger (txn_id BIGINT PRIMARY KEY, from_id BIGINT NOT NULL, to_id BIGINT NOT NULL, amount BIGINT NOT NULL, note TEXT NOT NULL)`,
		`CREATE TABLE doc_ephemeral (id BIGINT PRIMARY KEY, payload TEXT NOT NULL, cycle BIGINT NOT NULL)`,

		`CREATE TABLE col_accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, version BIGINT NOT NULL, updated_by TEXT NOT NULL) USING columnar`,
		`CREATE TABLE col_ledger (txn_id BIGINT PRIMARY KEY, from_id BIGINT NOT NULL, to_id BIGINT NOT NULL, amount BIGINT NOT NULL, note TEXT NOT NULL) USING columnar`,
		`CREATE TABLE col_ephemeral (id BIGINT PRIMARY KEY, payload TEXT NOT NULL, cycle BIGINT NOT NULL) USING columnar`,
		`CREATE TABLE col_wide (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL, body TEXT NOT NULL) USING columnar`,
	}
	for _, s := range stmts {
		if _, err := execMustOK(ctx, wc, cfg.QueryTimeout, s); err != nil {
			return err
		}
	}

	var docVals, colVals []string
	for id := 1; id <= cfg.NumAccounts; id++ {
		docVals = append(docVals, fmt.Sprintf("(%d, %d, 0, 'seed')", id, cfg.InitialBalance))
		colVals = append(colVals, fmt.Sprintf("(%d, %d, 0, 'seed')", id, cfg.InitialBalance))
	}
	if _, err := execMustOK(ctx, wc, cfg.QueryTimeout,
		`INSERT INTO doc_accounts (id, balance, version, updated_by) VALUES `+strings.Join(docVals, ",")); err != nil {
		return err
	}
	if _, err := execMustOK(ctx, wc, cfg.QueryTimeout,
		`INSERT INTO col_accounts (id, balance, version, updated_by) VALUES `+strings.Join(colVals, ",")); err != nil {
		return err
	}
	// Ensure initial columnar blocks are sealed cleanly once.
	if _, err := execMustOK(ctx, wc, cfg.QueryTimeout, `ALTER TABLE col_accounts SEAL`); err != nil {
		return err
	}
	return nil
}

func isRetryableSQLState(code string) bool {
	return code == "40001" || code == "40P01" || code == "55P03"
}

func runTransferWorker(
	ctx context.Context,
	addr string,
	cfg Config,
	cycle int,
	workerID int,
	storage StorageKind,
	seed int64,
	witness *Witness,
	nextTxnID *atomic.Int64,
	nextEphID *atomic.Int64,
	ackedThis *atomic.Int64,
	ambigCnt *atomic.Int64,
	retryCnt *atomic.Int64,
	setFatal func(error),
) {
	rng := rand.New(rand.NewSource(seed))
	wc, err := dialWire(ctx, addr, "regress", "postgres", fmt.Sprintf("crashchaos-w%d-%s", workerID, storage))
	if err != nil {
		return
	}
	defer wc.close()

	var localEphIDs []int64
	opSeq := 0
	for ctx.Err() == nil {
		opSeq++
		// Every 5th op on doc or col workers: insert or delete ephemeral rows.
		if (storage == StorageDoc || storage == StorageCol) && opSeq%5 == 0 {
			tbl := "doc_ephemeral"
			if storage == StorageCol {
				tbl = "col_ephemeral"
			}
			if len(localEphIDs) > 0 && rng.Intn(2) == 0 {
				// Delete an ephemeral row we know we inserted!
				idx := rng.Intn(len(localEphIDs))
				rowID := localEphIDs[idx]
				txnID := nextTxnID.Add(1) - 1
				// Record delete intent BEFORE sending DELETE so post-crash
				// verification can distinguish an ambiguous in-flight delete
				// from a lost acknowledged insert.
				if err := witness.Append(WitnessRecord{
					TxnID:   txnID,
					Kind:    KindIntentEphDel,
					Storage: storage,
					Cycle:   cycle,
					Worker:  workerID,
					RowID:   rowID,
				}); err != nil {
					setFatal(err)
					return
				}
				stmts := []string{
					`BEGIN`,
					fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, tbl, rowID),
				}
				acked, aborted, fatal := execTxnAndCommit(ctx, wc, cfg.QueryTimeout, stmts, ambigCnt, retryCnt)
				if fatal != nil {
					setFatal(fatal)
					return
				}
				if acked {
					if err := witness.Append(WitnessRecord{
						TxnID:   txnID,
						Kind:    KindEphemeralDel,
						Storage: storage,
						Cycle:   cycle,
						Worker:  workerID,
						RowID:   rowID,
					}); err != nil {
						setFatal(err)
						return
					}
					localEphIDs = append(localEphIDs[:idx], localEphIDs[idx+1:]...)
					ackedThis.Add(1)
				}
				if aborted {
					continue
				}
				continue
			}

			// Insert a new ephemeral row!
			rowID := nextEphID.Add(1) - 1
			txnID := nextTxnID.Add(1) - 1
			payload := fmt.Sprintf("eph-c%d-w%d-id%d-%s", cycle, workerID, rowID, strings.Repeat("x", 24+rng.Intn(64)))
			stmts := []string{
				`BEGIN`,
				fmt.Sprintf(`INSERT INTO %s (id, payload, cycle) VALUES (%d, '%s', %d)`, tbl, rowID, payload, cycle),
			}
			acked, aborted, fatal := execTxnAndCommit(ctx, wc, cfg.QueryTimeout, stmts, ambigCnt, retryCnt)
			if fatal != nil {
				setFatal(fatal)
				return
			}
			if acked {
				if err := witness.Append(WitnessRecord{
					TxnID:   txnID,
					Kind:    KindEphemeralIns,
					Storage: storage,
					Cycle:   cycle,
					Worker:  workerID,
					RowID:   rowID,
					Payload: payload,
				}); err != nil {
					setFatal(err)
					return
				}
				localEphIDs = append(localEphIDs, rowID)
				ackedThis.Add(1)
			}
			if aborted {
				continue
			}
			continue
		}

		// Standard bank/ledger conservation transfer!
		fromID := int64(1 + rng.Intn(cfg.NumAccounts))
		toID := int64(1 + rng.Intn(cfg.NumAccounts))
		if toID == fromID {
			toID = (toID % int64(cfg.NumAccounts)) + 1
		}
		amount := int64(1 + rng.Intn(25))
		txnID := nextTxnID.Add(1) - 1
		tag := fmt.Sprintf("c%d-w%d", cycle, workerID)

		var stmts []string
		switch storage {
		case StorageDoc:
			stmts = []string{
				`BEGIN`,
				fmt.Sprintf(`UPDATE doc_accounts SET balance = balance - %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, fromID),
				fmt.Sprintf(`UPDATE doc_accounts SET balance = balance + %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, toID),
				fmt.Sprintf(`INSERT INTO doc_ledger (txn_id, from_id, to_id, amount, note) VALUES (%d, %d, %d, %d, 'doc')`, txnID, fromID, toID, amount),
			}
		case StorageCol:
			stmts = []string{
				`BEGIN`,
				fmt.Sprintf(`UPDATE col_accounts SET balance = balance - %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, fromID),
				fmt.Sprintf(`UPDATE col_accounts SET balance = balance + %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, toID),
				fmt.Sprintf(`INSERT INTO col_ledger (txn_id, from_id, to_id, amount, note) VALUES (%d, %d, %d, %d, 'col')`, txnID, fromID, toID, amount),
			}
		case StorageCross:
			// Cross-storage atomic commit: debit doc_accounts, credit col_accounts
			// (or reverse), writing matching ledger entries to BOTH engines.
			docID, colID := fromID, toID
			if rng.Intn(2) == 0 {
				stmts = []string{
					`BEGIN`,
					fmt.Sprintf(`UPDATE doc_accounts SET balance = balance - %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, docID),
					fmt.Sprintf(`UPDATE col_accounts SET balance = balance + %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, colID),
					fmt.Sprintf(`INSERT INTO doc_ledger (txn_id, from_id, to_id, amount, note) VALUES (%d, %d, %d, %d, 'cross_d2c')`, txnID, docID, colID, amount),
					fmt.Sprintf(`INSERT INTO col_ledger (txn_id, from_id, to_id, amount, note) VALUES (%d, %d, %d, %d, 'cross_d2c')`, txnID, docID, colID, amount),
				}
			} else {
				// Use negative amount sentinel? No — keep amount positive and encode direction in from/to + negative?
				// Encode direction explicitly by storing amount=-amount? Better: note='cross_c2d' with positive amount!
				stmts = []string{
					`BEGIN`,
					fmt.Sprintf(`UPDATE col_accounts SET balance = balance - %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, colID),
					fmt.Sprintf(`UPDATE doc_accounts SET balance = balance + %d, version = version + 1, updated_by = '%s' WHERE id = %d`, amount, tag, docID),
					fmt.Sprintf(`INSERT INTO doc_ledger (txn_id, from_id, to_id, amount, note) VALUES (%d, %d, %d, %d, 'cross_c2d')`, txnID, colID, docID, amount),
					fmt.Sprintf(`INSERT INTO col_ledger (txn_id, from_id, to_id, amount, note) VALUES (%d, %d, %d, %d, 'cross_c2d')`, txnID, colID, docID, amount),
				}
				// Canonicalize witness as negative Amount for c2d so verify can distinguish direction cleanly.
				amount = -amount
			}
		}

		acked, aborted, fatal := execTxnAndCommit(ctx, wc, cfg.QueryTimeout, stmts, ambigCnt, retryCnt)
		if fatal != nil {
			setFatal(fatal)
			return
		}
		if acked {
			if err := witness.Append(WitnessRecord{
				TxnID:   txnID,
				Kind:    KindTransfer,
				Storage: storage,
				Cycle:   cycle,
				Worker:  workerID,
				FromID:  fromID,
				ToID:    toID,
				Amount:  amount,
			}); err != nil {
				setFatal(err)
				return
			}
			ackedThis.Add(1)
		}
		if aborted {
			time.Sleep(time.Duration(1+rng.Intn(5)) * time.Millisecond)
		}
	}
}

func runWideColumnarWorker(
	ctx context.Context,
	addr string,
	cfg Config,
	cycle int,
	workerID int,
	seed int64,
	witness *Witness,
	nextTxnID *atomic.Int64,
	nextWide *atomic.Int64,
	ackedThis *atomic.Int64,
	ambigCnt *atomic.Int64,
	retryCnt *atomic.Int64,
	sealCnt *atomic.Int64,
	anlyzCnt *atomic.Int64,
	setFatal func(error),
) {
	rng := rand.New(rand.NewSource(seed))
	wc, err := dialWire(ctx, addr, "regress", "postgres", fmt.Sprintf("crashchaos-wide-%d", workerID))
	if err != nil {
		return
	}
	defer wc.close()

	var knownIDs []int64
	opSeq := 0
	for ctx.Err() == nil {
		opSeq++
		switch opSeq % 5 {
		case 1, 2:
			// Wide multi-row batch INSERT inside explicit txn.
			count := int64(cfg.WideBatchRows)
			startID := nextWide.Add(count) - count
			txnID := nextTxnID.Add(1) - 1
			valBase := int64(cycle*1000 + opSeq*10)
			tag := fmt.Sprintf("c%d_w%d_t%d", cycle, workerID, txnID)
			var vals []string
			for i := int64(0); i < count; i++ {
				id := startID + i
				grp := id % 7
				val := valBase + i
				body := fmt.Sprintf("wide-body-%d-grp%d-%s", id, grp, strings.Repeat("W", 32))
				vals = append(vals, fmt.Sprintf("(%d, %d, %d, '%s', '%s')", id, grp, val, tag, body))
			}
			stmts := []string{
				`BEGIN`,
				`INSERT INTO col_wide (id, grp, val, tag, body) VALUES ` + strings.Join(vals, ","),
			}
			acked, _, fatal := execTxnAndCommit(ctx, wc, cfg.QueryTimeout, stmts, ambigCnt, retryCnt)
			if fatal != nil {
				setFatal(fatal)
				return
			}
			if acked {
				if err := witness.Append(WitnessRecord{
					TxnID:   txnID,
					Kind:    KindWideBatchIns,
					Storage: StorageCol,
					Cycle:   cycle,
					Worker:  workerID,
					StartID: startID,
					Count:   count,
					ValBase: valBase,
					Tag:     tag,
				}); err != nil {
					setFatal(err)
					return
				}
				// Track a few IDs for subsequent UPDATE/DELETE.
				knownIDs = append(knownIDs, startID, startID+count/2, startID+count-1)
				ackedThis.Add(1)
			}
		case 3:
			// UPDATE a row in col_wide (tests columnar UPDATE + VCLF durability).
			if len(knownIDs) == 0 {
				continue
			}
			rowID := knownIDs[rng.Intn(len(knownIDs))]
			delta := int64(1 + rng.Intn(17))
			txnID := nextTxnID.Add(1) - 1
			if err := witness.Append(WitnessRecord{
				TxnID:   txnID,
				Kind:    KindIntentWideUpd,
				Storage: StorageCol,
				Cycle:   cycle,
				Worker:  workerID,
				RowID:   rowID,
				Delta:   delta,
			}); err != nil {
				setFatal(err)
				return
			}
			stmts := []string{
				`BEGIN`,
				fmt.Sprintf(`UPDATE col_wide SET val = val + %d WHERE id = %d`, delta, rowID),
			}
			acked, _, fatal := execTxnAndCommit(ctx, wc, cfg.QueryTimeout, stmts, ambigCnt, retryCnt)
			if fatal != nil {
				setFatal(fatal)
				return
			}
			if acked {
				if err := witness.Append(WitnessRecord{
					TxnID:   txnID,
					Kind:    KindWideRowUpd,
					Storage: StorageCol,
					Cycle:   cycle,
					Worker:  workerID,
					RowID:   rowID,
					Delta:   delta,
				}); err != nil {
					setFatal(err)
					return
				}
				ackedThis.Add(1)
			}
		case 4:
			// DELETE a row in col_wide (tests columnar DELETE + tombstones + seal).
			if len(knownIDs) == 0 {
				continue
			}
			idx := rng.Intn(len(knownIDs))
			rowID := knownIDs[idx]
			txnID := nextTxnID.Add(1) - 1
			if err := witness.Append(WitnessRecord{
				TxnID:   txnID,
				Kind:    KindIntentWideDel,
				Storage: StorageCol,
				Cycle:   cycle,
				Worker:  workerID,
				RowID:   rowID,
			}); err != nil {
				setFatal(err)
				return
			}
			stmts := []string{
				`BEGIN`,
				fmt.Sprintf(`DELETE FROM col_wide WHERE id = %d`, rowID),
			}
			acked, _, fatal := execTxnAndCommit(ctx, wc, cfg.QueryTimeout, stmts, ambigCnt, retryCnt)
			if fatal != nil {
				setFatal(fatal)
				return
			}
			if acked {
				if err := witness.Append(WitnessRecord{
					TxnID:   txnID,
					Kind:    KindWideRowDel,
					Storage: StorageCol,
					Cycle:   cycle,
					Worker:  workerID,
					RowID:   rowID,
				}); err != nil {
					setFatal(err)
					return
				}
				knownIDs = append(knownIDs[:idx], knownIDs[idx+1:]...)
				ackedThis.Add(1)
			}
		case 0:
			// Synchronous SealWideColumnar via ALTER TABLE ... SEAL + ANALYZE!
			target := "col_wide"
			switch (cycle + opSeq) % 3 {
			case 1:
				target = "col_accounts"
			case 2:
				target = "col_ledger"
			}
			if !cfg.DisableWideSeal || target != "col_wide" {
				qctx, cancel := context.WithTimeout(ctx, cfg.QueryTimeout)
				res, err := wc.exec(qctx, `ALTER TABLE `+target+` SEAL`)
				cancel()
				if err != nil {
					return
				}
				if res.Err != nil {
					if isRetryableSQLState(res.Err.Code) {
						retryCnt.Add(1)
						continue
					}
					setFatal(fmt.Errorf("ALTER TABLE %s SEAL: %w", target, res.Err))
					return
				}
				sealCnt.Add(1)
			}

			qctx, cancel := context.WithTimeout(ctx, cfg.QueryTimeout)
			res, err := wc.exec(qctx, `ANALYZE `+target)
			cancel()
			if err != nil {
				return
			}
			if res.Err != nil {
				if isRetryableSQLState(res.Err.Code) {
					retryCnt.Add(1)
					continue
				}
				setFatal(fmt.Errorf("ANALYZE %s: %w", target, res.Err))
				return
			}
			anlyzCnt.Add(1)
		}
	}
}

func execTxnAndCommit(
	ctx context.Context,
	wc *wireConn,
	timeout time.Duration,
	stmts []string,
	ambigCnt *atomic.Int64,
	retryCnt *atomic.Int64,
) (acked bool, aborted bool, fatal error) {
	for _, s := range stmts {
		qctx, cancel := context.WithTimeout(ctx, timeout)
		res, err := wc.exec(qctx, s)
		cancel()
		if err != nil {
			// Transport dropped (expected during SIGKILL) before COMMIT sent.
			return false, true, nil
		}
		if res.Err != nil {
			qctx2, cancel2 := context.WithTimeout(ctx, timeout)
			_, _ = wc.exec(qctx2, `ROLLBACK`)
			cancel2()
			if isRetryableSQLState(res.Err.Code) {
				retryCnt.Add(1)
				return false, true, nil
			}
			return false, false, fmt.Errorf("unexpected SQL error on %q: %w", truncateSQL(s), res.Err)
		}
	}
	qctx, cancel := context.WithTimeout(ctx, timeout)
	res, err := wc.exec(qctx, `COMMIT`)
	cancel()
	// CRITICAL: If CommandComplete ("COMMIT") arrived on the wire, treat the
	// transaction as ACKNOWLEDGED even if EOF occurred before ReadyForQuery!
	if res.SawCmdComplete && res.CommandTag == "COMMIT" && res.Err == nil {
		return true, false, nil
	}
	if err != nil {
		ambigCnt.Add(1)
		return false, true, nil
	}
	if res.Err != nil {
		qctx2, cancel2 := context.WithTimeout(ctx, timeout)
		_, _ = wc.exec(qctx2, `ROLLBACK`)
		cancel2()
		if isRetryableSQLState(res.Err.Code) {
			retryCnt.Add(1)
			return false, true, nil
		}
		return false, false, fmt.Errorf("unexpected SQL error on COMMIT: %w", res.Err)
	}
	// Unexpected command tag on COMMIT (e.g. ROLLBACK due to aborted txn).
	if res.CommandTag == "ROLLBACK" {
		retryCnt.Add(1)
		return false, true, nil
	}
	return false, false, fmt.Errorf("unexpected COMMIT command tag %q", res.CommandTag)
}
