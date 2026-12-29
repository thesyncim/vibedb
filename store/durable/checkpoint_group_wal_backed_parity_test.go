package durable

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func createWALBackedTable(t *testing.T, dir, filename string, opaque bool) (*os.File, *Table, Options) {
	t.Helper()
	opts := Options{
		Durability:        DurabilityBufferedVisible,
		OpaqueValues:      opaque,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	f, err := os.OpenFile(filepath.Join(dir, filename), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", filename, err)
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatalf("Create(%s): %v", filename, err)
	}
	return f, tbl, opts
}

func openWALBackedTableFile(t *testing.T, dir, filename string) *os.File {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, filename), os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open %s: %v", filename, err)
	}
	return f
}

func TestCheckpointGroupWALBackedSeededActivationAndBind(t *testing.T) {
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}

	t.Run("journal_less", func(t *testing.T) {
		dir := t.TempDir()
		sysFile, sysTbl, _ := createWALBackedTable(t, dir, "system.vjc", true)
		userFile, userTbl, _ := createWALBackedTable(t, dir, "user.vjc", false)
		defer func() {
			_ = sysTbl.Close()
			_ = userTbl.Close()
			_ = sysFile.Close()
			_ = userFile.Close()
		}()

		log, err := NewTxnLog(dir, TxnLogOptions{})
		if err != nil {
			t.Fatalf("NewTxnLog: %v", err)
		}
		defer func() { _ = log.Close() }()

		members := []NamedTable{
			{Name: "system", Table: sysTbl},
			{Name: "user", Table: userTbl},
		}
		seed := CheckpointGroupSeed{
			Applied:  9,
			Member:   "system",
			Envelope: []byte(`{"state":"imported"}`),
			Images: []CheckpointGroupSeedImage{
				{Table: userTbl, Generation: userTbl.Generation()},
			},
		}
		// Stale witness generation must be rejected with ErrCheckpointGroupSeedChanged.
		badSeed := seed
		badSeed.Images = []CheckpointGroupSeedImage{
			{Table: userTbl, Generation: userTbl.Generation() + 1},
		}
		if _, err := NewSeededCheckpointGroup(log, members, badSeed, CheckpointGroupOptions{WALBacked: true}); !errors.Is(err, ErrCheckpointGroupSeedChanged) {
			t.Fatalf("stale seed witness = %v, want ErrCheckpointGroupSeedChanged", err)
		}

		group, err := NewSeededCheckpointGroup(log, members, seed, CheckpointGroupOptions{
			WALBacked:       true,
			CheckpointEvery: 8,
		})
		if err != nil {
			t.Fatalf("NewSeededCheckpointGroup(WALBacked): %v", err)
		}
		defer func() { _ = group.Close() }()

		if !group.IsWALBacked() || !group.SeedPending() || !group.SeedActivationPending() {
			t.Fatalf("initial seeded state = wal:%v pending:%v activation:%v",
				group.IsWALBacked(), group.SeedPending(), group.SeedActivationPending())
		}
		if got, ok := group.SeedAppliedIndex(); !ok || got != 9 {
			t.Fatalf("SeedAppliedIndex = %d, %v; want 9, true", got, ok)
		}
		if seeded, err := group.ValidateSeedState(9, "system", seed.Envelope); err != nil || !seeded {
			t.Fatalf("ValidateSeedState = %v, %v; want true, nil", seeded, err)
		}

		// Ordinary Update before Seed must fail with ErrCheckpointGroupSequence.
		if err := group.Update(1, members, limits, func(b *DatabaseBatch) error {
			sb, err := b.TableHandle(sysTbl)
			if err != nil {
				return err
			}
			return sb.Put([]byte("k"), []byte("v"))
		}); !errors.Is(err, ErrCheckpointGroupSequence) {
			t.Fatalf("Update before Seed = %v, want ErrCheckpointGroupSequence", err)
		}

		// Seed commits txn 1 at applied 9 and checkpoints checkpoint.roots.
		if err := group.Seed(seed, members[0], limits, []byte("state")); err != nil {
			t.Fatalf("group.Seed: %v", err)
		}
		if group.SeedPending() || !group.SeedStateAuthoritative() || !group.SeedActivationPending() {
			t.Fatalf("post-Seed state = pending:%v auth:%v activation:%v",
				group.SeedPending(), group.SeedStateAuthoritative(), group.SeedActivationPending())
		}
		if got, found, err := sysTbl.AppendRaw(nil, []byte("state")); err != nil || !found || !bytes.Equal(got, seed.Envelope) {
			t.Fatalf("seed row = %q, found=%v, err=%v", got, found, err)
		}

		// Idempotent Seed retry succeeds; tampered envelope fails.
		if err := group.Seed(seed, members[0], limits, []byte("state")); err != nil {
			t.Fatalf("idempotent group.Seed retry: %v", err)
		}
		tampered := seed
		tampered.Envelope = []byte(`{"state":"tampered"}`)
		if err := group.Seed(tampered, members[0], limits, []byte("state")); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("tampered Seed retry = %v, want ErrCheckpointGroupCorrupt", err)
		}

		// Advancing applied before same-index snapshot-base binding must fail.
		if err := group.Update(10, members, limits, func(b *DatabaseBatch) error {
			sb, err := b.TableHandle(sysTbl)
			if err != nil {
				return err
			}
			return sb.Put([]byte("state"), []byte(`{"state":"bound"}`))
		}); !errors.Is(err, ErrCheckpointGroupSequence) {
			t.Fatalf("advancing Update before bind = %v, want ErrCheckpointGroupSequence", err)
		}

		// Same-index binding at applied 9 completes activation once checkpointed.
		if err := group.Update(9, members, limits, func(b *DatabaseBatch) error {
			sb, err := b.TableHandle(sysTbl)
			if err != nil {
				return err
			}
			return sb.Put([]byte("state"), []byte(`{"state":"bound"}`))
		}); err != nil {
			t.Fatalf("same-index bind Update: %v", err)
		}
		if group.SeedStateAuthoritative() {
			t.Fatal("SeedStateAuthoritative remained true after bind update")
		}
		if err := group.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after bind: %v", err)
		}
		if group.SeedActivationPending() {
			t.Fatal("SeedActivationPending remained true after certified bind update")
		}

		// Normal updates now advance beyond the seeded cut.
		if err := group.Update(10, members, limits, func(b *DatabaseBatch) error {
			ub, err := b.TableHandle(userTbl)
			if err != nil {
				return err
			}
			return ub.Put([]byte("row3"), []byte(`{"value":"live"}`))
		}); err != nil {
			t.Fatalf("post-bind Update(10): %v", err)
		}
		if got := group.AppliedIndex(); got != 10 {
			t.Fatalf("AppliedIndex = %d, want 10", got)
		}
	})

	t.Run("adopt_staged_member", func(t *testing.T) {
		dir := t.TempDir()
		sysFile, sysTbl, _ := createWALBackedTable(t, dir, "system.vjc", true)
		userFile, userTbl, _ := createWALBackedTable(t, dir, "user.vjc", false)
		defer func() {
			_ = sysTbl.Close()
			_ = userTbl.Close()
			_ = sysFile.Close()
			_ = userFile.Close()
		}()

		// Stage a standalone mutation (mints a buffered .rjournal on userTbl).
		if _, err := userTbl.Put([]byte("row"), []byte(`{"value":"staged"}`)); err != nil {
			t.Fatalf("user.Put: %v", err)
		}
		if err := userTbl.Flush(); err != nil {
			t.Fatalf("user.Flush: %v", err)
		}
		// One more pending mutation that prepareCheckpointGroupSeed must flush.
		if _, err := userTbl.Put([]byte("row2"), []byte(`{"value":"pending"}`)); err != nil {
			t.Fatalf("user.Put(row2): %v", err)
		}
		log, err := NewTxnLog(dir, TxnLogOptions{})
		if err != nil {
			t.Fatalf("NewTxnLog: %v", err)
		}
		defer func() { _ = log.Close() }()

		members := []NamedTable{
			{Name: "system", Table: sysTbl},
			{Name: "user", Table: userTbl},
		}
		seed := CheckpointGroupSeed{
			Applied:  9,
			Member:   "system",
			Envelope: []byte(`{"state":"imported"}`),
			Images: []CheckpointGroupSeedImage{
				{Table: userTbl, Generation: userTbl.Generation()},
			},
		}
		// Non-empty seed member must be rejected when not covered by seed.Images.
		if _, err := sysTbl.Put([]byte("pre"), []byte("dirty")); err != nil {
			t.Fatalf("sys.Put(pre): %v", err)
		}
		if _, err := NewSeededCheckpointGroup(log, members, seed, CheckpointGroupOptions{
			WALBacked:              true,
			WALBackedAdoptExisting: true,
		}); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("non-empty seed member = %v, want ErrCheckpointGroupCorrupt", err)
		}
		if _, err := sysTbl.Delete([]byte("pre")); err != nil {
			t.Fatalf("sys.Delete(pre): %v", err)
		}
		if err := sysTbl.Flush(); err != nil {
			t.Fatalf("sys.Flush: %v", err)
		}

		// With the staged non-seed member flushed, WALBackedAdoptExisting adopts it cleanly.
		seed.Images[0].Generation = userTbl.Generation()
		if err := userTbl.Flush(); err != nil {
			t.Fatalf("user.Flush(2): %v", err)
		}
		seed.Images[0].Generation = userTbl.Generation()
		group, err := NewSeededCheckpointGroup(log, members, seed, CheckpointGroupOptions{
			WALBacked:              true,
			WALBackedAdoptExisting: true,
			CheckpointEvery:        8,
		})
		if err != nil {
			t.Fatalf("NewSeededCheckpointGroup(adopt): %v", err)
		}
		defer func() { _ = group.Close() }()
		if err := group.Seed(seed, members[0], limits, []byte("state")); err != nil {
			t.Fatalf("group.Seed(adopt): %v", err)
		}
		if got, found, err := userTbl.AppendRaw(nil, []byte("row2")); err != nil || !found || !bytes.Equal(got, []byte(`{"value":"pending"}`)) {
			t.Fatalf("staged row2 = %q, found=%v, err=%v", got, found, err)
		}
	})
}

func TestCheckpointGroupWALBackedOpenSeedPendingAndSnapshotTarget(t *testing.T) {
	dir := t.TempDir()
	sysFile, sysTbl, sysOpts := createWALBackedTable(t, dir, "system.vjc", true)
	userFile, userTbl, userOpts := createWALBackedTable(t, dir, "user.vjc", false)
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	members := []NamedTable{
		{Name: "system", Table: sysTbl},
		{Name: "user", Table: userTbl},
	}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{WALBacked: true})
	if err != nil {
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close: %v", err)
	}
	_ = log.Close()
	_ = sysTbl.Close()
	_ = userTbl.Close()
	_ = sysFile.Close()
	_ = userFile.Close()

	reopen := func(seedMember string, snapshot bool) ([]*Table, *TxnLog, *CheckpointGroup, error) {
		sf := openWALBackedTableFile(t, dir, "system.vjc")
		uf := openWALBackedTableFile(t, dir, "user.vjc")
		reqs := []TransactionTableOpen{
			{File: sf, Options: sysOpts},
			{File: uf, Options: userOpts},
		}
		names := []string{"system", "user"}
		opts := CheckpointGroupOptions{WALBacked: true}
		var (
			tbls []*Table
			l    *TxnLog
			g    *CheckpointGroup
			e    error
		)
		if snapshot {
			tbls, l, g, e = OpenTablesWithSnapshotCheckpointGroup(dir, TxnLogOptions{}, reqs, names, seedMember, opts)
		} else {
			tbls, l, g, e = OpenTablesWithSeededCheckpointGroup(dir, TxnLogOptions{}, reqs, names, seedMember, opts)
		}
		if e != nil {
			_ = sf.Close()
			_ = uf.Close()
		}
		return tbls, l, g, e
	}

	// seedMember outside fixed membership is rejected.
	if _, _, _, err := reopen("missing", false); !errors.Is(err, ErrTxnTable) {
		t.Fatalf("outside seedMember = %v, want ErrTxnTable", err)
	}
	// Non-seeded snapshot target reopen at cut <= 1 fails with ErrCheckpointGroupSeedChanged.
	if _, _, _, err := reopen("system", true); !errors.Is(err, ErrCheckpointGroupSeedChanged) {
		t.Fatalf("snapshot reopen at cut 0 = %v, want ErrCheckpointGroupSeedChanged", err)
	}

	// Seeded reopen succeeds for cut 0 and lets us advance sequentially to applied 2.
	tbls, l, g, err := reopen("system", false)
	if err != nil {
		t.Fatalf("OpenTablesWithSeededCheckpointGroup(WALBacked): %v", err)
	}
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	live := []NamedTable{{Name: "system", Table: tbls[0]}, {Name: "user", Table: tbls[1]}}
	for _, applied := range []uint64{1, 2} {
		if err := g.Update(applied, live, limits, func(b *DatabaseBatch) error {
			sb, err := b.TableHandle(tbls[0])
			if err != nil {
				return err
			}
			return sb.Put([]byte("k"), []byte("v"))
		}); err != nil {
			t.Fatalf("Update(%d): %v", applied, err)
		}
	}
	if err := g.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	_ = g.Close()
	_ = l.Close()
	for _, tbl := range tbls {
		_ = tbl.Close()
	}

	// Non-seeded store at applied 2 is still rejected by snapshot target reopen
	// (matches format-0 certificate.seedApplied <= 1).
	if _, _, _, err := reopen("system", true); !errors.Is(err, ErrCheckpointGroupSeedChanged) {
		t.Fatalf("non-seeded snapshot reopen at applied 2 = %v, want ErrCheckpointGroupSeedChanged", err)
	}

	// A seeded WAL-backed group with seedApplied > 1 reopens as a snapshot target
	// both before Seed() (cut 0) and after Seed().
	seedDir := t.TempDir()
	sFile, sTbl, sOpts := createWALBackedTable(t, seedDir, "system.vjc", true)
	uFile, uTbl, uOpts := createWALBackedTable(t, seedDir, "user.vjc", false)
	sLog, err := NewTxnLog(seedDir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog(seed): %v", err)
	}
	seedEnv := []byte("snapshot-seed-envelope")
	seed := CheckpointGroupSeed{
		Applied:  2,
		Member:   "system",
		Envelope: seedEnv,
		Images:   []CheckpointGroupSeedImage{{Table: uTbl, Generation: uTbl.Generation()}},
	}
	sGroup, err := NewSeededCheckpointGroup(sLog, []NamedTable{
		{Name: "system", Table: sTbl},
		{Name: "user", Table: uTbl},
	}, seed, CheckpointGroupOptions{WALBacked: true})
	if err != nil {
		t.Fatalf("NewSeededCheckpointGroup(WALBacked): %v", err)
	}
	_ = sGroup.Close()
	_ = sLog.Close()
	_ = sTbl.Close()
	_ = uTbl.Close()
	_ = sFile.Close()
	_ = uFile.Close()

	sf := openWALBackedTableFile(t, seedDir, "system.vjc")
	uf := openWALBackedTableFile(t, seedDir, "user.vjc")
	tbls, l, g, err = OpenTablesWithSnapshotCheckpointGroup(seedDir, TxnLogOptions{}, []TransactionTableOpen{
		{File: sf, Options: sOpts},
		{File: uf, Options: uOpts},
	}, []string{"system", "user"}, "system", CheckpointGroupOptions{WALBacked: true})
	if err != nil {
		_ = sf.Close()
		_ = uf.Close()
		t.Fatalf("OpenTablesWithSnapshotCheckpointGroup(WALBacked, seeded): %v", err)
	}
	defer func() {
		_ = g.Close()
		_ = l.Close()
		for _, tbl := range tbls {
			_ = tbl.Close()
		}
	}()
	if !g.IsWALBacked() || !g.SeedActivationPending() || g.AppliedIndex() != 0 {
		t.Fatalf("seeded snapshot reopened = wal:%v pending:%v applied:%d, want true/true/0",
			g.IsWALBacked(), g.SeedActivationPending(), g.AppliedIndex())
	}
}

func TestCheckpointGroupWALBackedMembershipTransitionNoAdopt(t *testing.T) {
	dir := t.TempDir()
	extraDir := t.TempDir()
	sysFile, sysTbl, sysOpts := createWALBackedTable(t, dir, "system.vjc", true)
	userFile, userTbl, userOpts := createWALBackedTable(t, dir, "user.vjc", false)
	extraFile, extraTbl, extraOpts := createWALBackedTable(t, extraDir, "extra.vjc", false)

	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	sourceMembers := []NamedTable{
		{Name: "system", Table: sysTbl},
		{Name: "user", Table: userTbl},
	}
	group, err := NewCheckpointGroup(log, sourceMembers, CheckpointGroupOptions{
		WALBacked:              true,
		WALBackedAdoptExisting: false,
	})
	if err != nil {
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	if err := group.Update(1, sourceMembers, limits, func(b *DatabaseBatch) error {
		sb, err := b.TableHandle(sysTbl)
		if err != nil {
			return err
		}
		return sb.Put([]byte("meta"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Update(1): %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1): %v", err)
	}

	auth := sha256.Sum256([]byte("wal-backed-native-membership-auth"))
	targetMembers := []NamedTable{
		{Name: "system", Table: sysTbl},
		{Name: "user", Table: userTbl},
		{Name: "extra", Table: extraTbl},
	}
	witness, err := group.PrepareMembershipTransition(targetMembers, auth)
	if err != nil {
		t.Fatalf("PrepareMembershipTransition(no adopt): %v", err)
	}
	if err := group.ObserveMembershipTransition(witness, auth); err != nil {
		t.Fatalf("ObserveMembershipTransition(no adopt): %v", err)
	}

	// Commit one source control entry before finalizing.
	if err := group.Update(2, sourceMembers, limits, func(b *DatabaseBatch) error {
		sb, err := b.TableHandle(sysTbl)
		if err != nil {
			return err
		}
		return sb.Put([]byte("meta"), []byte("v2"))
	}); err != nil {
		t.Fatalf("Update(2): %v", err)
	}
	cmdDigest := sha256.Sum256([]byte("control-entry-2"))
	if err := group.FinalizeMembershipTransition(witness, auth, 2, cmdDigest); err != nil {
		t.Fatalf("FinalizeMembershipTransition(no adopt): %v", err)
	}
	if err := group.ObserveCommittedSourceMembershipTransition(witness, auth, 2, cmdDigest); err != nil {
		t.Fatalf("ObserveCommittedSourceMembershipTransition(no adopt): %v", err)
	}

	_ = group.Close()
	_ = log.Close()
	_ = sysTbl.Close()
	_ = userTbl.Close()
	_ = extraTbl.Close()
	_ = sysFile.Close()
	_ = userFile.Close()
	_ = extraFile.Close()

	// Move staged journal-less extra.vjc into dir for membership-transition reopen.
	if err := os.Rename(filepath.Join(extraDir, "extra.vjc"), filepath.Join(dir, "extra.vjc")); err != nil {
		t.Fatalf("move extra.vjc: %v", err)
	}

	// Reopen via OpenTablesWithCheckpointMembershipTransition without WALBackedAdoptExisting.
	sf := openWALBackedTableFile(t, dir, "system.vjc")
	uf := openWALBackedTableFile(t, dir, "user.vjc")
	ef := openWALBackedTableFile(t, dir, "extra.vjc")
	tbls, l, g, err := OpenTablesWithCheckpointMembershipTransition(
		dir,
		TxnLogOptions{},
		[]TransactionTableOpen{
			{File: sf, Options: sysOpts},
			{File: uf, Options: userOpts},
			{File: ef, Options: extraOpts},
		},
		[]string{"system", "user", "extra"},
		witness,
		auth,
		CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: false},
	)
	if err != nil {
		_ = sf.Close()
		_ = uf.Close()
		_ = ef.Close()
		t.Fatalf("OpenTablesWithCheckpointMembershipTransition(no adopt): %v", err)
	}
	defer func() {
		_ = g.Close()
		_ = l.Close()
		for _, tbl := range tbls {
			_ = tbl.Close()
		}
	}()
	if !g.IsWALBacked() || g.AppliedIndex() != 2 {
		t.Fatalf("reopened group = wal:%v applied:%d, want true/2", g.IsWALBacked(), g.AppliedIndex())
	}
	if got, found, err := tbls[0].AppendRaw(nil, []byte("meta")); err != nil || !found || !bytes.Equal(got, []byte("v2")) {
		t.Fatalf("system meta = %q, found=%v, err=%v", got, found, err)
	}
	// Verify the expanded group can apply further transitions.
	expanded := []NamedTable{
		{Name: "system", Table: tbls[0]},
		{Name: "user", Table: tbls[1]},
		{Name: "extra", Table: tbls[2]},
	}
	if err := g.Update(3, expanded, limits, func(b *DatabaseBatch) error {
		eb, err := b.TableHandle(tbls[2])
		if err != nil {
			return err
		}
		return eb.Put([]byte("after"), []byte(`{"ok":true}`))
	}); err != nil {
		t.Fatalf("expanded Update(3): %v", err)
	}
}

func TestCheckpointGroupWALBackedSeededReopenPersistence(t *testing.T) {
	dir := t.TempDir()
	sysFile, sysTbl, sysOpts := createWALBackedTable(t, dir, "system.vjc", true)
	userFile, userTbl, userOpts := createWALBackedTable(t, dir, "user.vjc", false)
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	members := []NamedTable{
		{Name: "system", Table: sysTbl},
		{Name: "user", Table: userTbl},
	}
	seed := CheckpointGroupSeed{
		Applied:  9,
		Member:   "system",
		Envelope: []byte(`{"state":"imported-persist"}`),
		Images: []CheckpointGroupSeedImage{
			{Table: userTbl, Generation: userTbl.Generation()},
		},
	}
	group, err := NewSeededCheckpointGroup(log, members, seed, CheckpointGroupOptions{
		WALBacked:       true,
		CheckpointEvery: 8,
	})
	if err != nil {
		t.Fatalf("NewSeededCheckpointGroup: %v", err)
	}
	_ = group.Close()
	_ = log.Close()
	_ = sysTbl.Close()
	_ = userTbl.Close()
	_ = sysFile.Close()
	_ = userFile.Close()

	reopen := func(seedMember string) ([]*Table, *TxnLog, *CheckpointGroup, error) {
		sf := openWALBackedTableFile(t, dir, "system.vjc")
		uf := openWALBackedTableFile(t, dir, "user.vjc")
		tbls, l, g, e := OpenTablesWithSeededCheckpointGroup(
			dir, TxnLogOptions{},
			[]TransactionTableOpen{
				{File: sf, Options: sysOpts},
				{File: uf, Options: userOpts},
			},
			[]string{"system", "user"},
			seedMember,
			CheckpointGroupOptions{WALBacked: true, CheckpointEvery: 8},
		)
		if e != nil {
			_ = sf.Close()
			_ = uf.Close()
		}
		return tbls, l, g, e
	}
	closeAll := func(tbls []*Table, l *TxnLog, g *CheckpointGroup) {
		_ = g.Close()
		_ = l.Close()
		for _, tbl := range tbls {
			_ = tbl.Close()
		}
	}

	// Wrong seedPendingMember must be rejected on reopen from persisted checkpoint.roots.
	if _, _, _, err := reopen("user"); !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("wrong seedMember reopen = %v, want ErrCheckpointGroupCorrupt", err)
	}

	// Phase 1: Reopen at cut 0 before Seed().
	tbls, l, g, err := reopen("system")
	if err != nil {
		t.Fatalf("reopen phase 1: %v", err)
	}
	if !g.SeedPending() || !g.SeedActivationPending() || g.SeedStateAuthoritative() {
		t.Fatalf("phase 1 flags = pending:%v activation:%v auth:%v",
			g.SeedPending(), g.SeedActivationPending(), g.SeedStateAuthoritative())
	}
	if got, ok := g.SeedAppliedIndex(); !ok || got != 9 {
		t.Fatalf("phase 1 SeedAppliedIndex = %d, %v; want 9, true", got, ok)
	}
	if seeded, err := g.ValidateSeedState(9, "system", seed.Envelope); err != nil || !seeded {
		t.Fatalf("phase 1 ValidateSeedState = %v, %v", seeded, err)
	}
	if seeded, err := g.ValidateSeedState(9, "system", []byte(`{"state":"wrong"}`)); !seeded || !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("phase 1 tampered ValidateSeedState = %v, %v; want true, ErrCheckpointGroupCorrupt", seeded, err)
	}

	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	live := []NamedTable{{Name: "system", Table: tbls[0]}, {Name: "user", Table: tbls[1]}}
	if err := g.Seed(seed, live[0], limits, []byte("state")); err != nil {
		t.Fatalf("Seed after reopen: %v", err)
	}
	closeAll(tbls, l, g)

	// Phase 2: Reopen right after Seed() (applied=9, txn=1).
	tbls, l, g, err = reopen("system")
	if err != nil {
		t.Fatalf("reopen phase 2: %v", err)
	}
	if g.SeedPending() || !g.SeedStateAuthoritative() || !g.SeedActivationPending() {
		t.Fatalf("phase 2 flags = pending:%v auth:%v activation:%v",
			g.SeedPending(), g.SeedStateAuthoritative(), g.SeedActivationPending())
	}
	if seeded, err := g.ValidateSeedState(9, "system", seed.Envelope); err != nil || !seeded {
		t.Fatalf("phase 2 ValidateSeedState = %v, %v", seeded, err)
	}

	live = []NamedTable{{Name: "system", Table: tbls[0]}, {Name: "user", Table: tbls[1]}}
	// Bind update at applied 9 advances txn to 2.
	if err := g.Update(9, live, limits, func(b *DatabaseBatch) error {
		sb, err := b.TableHandle(tbls[0])
		if err != nil {
			return err
		}
		return sb.Put([]byte("state"), []byte(`{"state":"bound"}`))
	}); err != nil {
		t.Fatalf("bind Update(9): %v", err)
	}
	if err := g.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after bind: %v", err)
	}
	closeAll(tbls, l, g)

	// Phase 3: Reopen after bind checkpoint (applied=9, txn=2).
	tbls, l, g, err = reopen("system")
	if err != nil {
		t.Fatalf("reopen phase 3: %v", err)
	}
	defer closeAll(tbls, l, g)
	if g.SeedPending() || g.SeedStateAuthoritative() || g.SeedActivationPending() {
		t.Fatalf("phase 3 flags = pending:%v auth:%v activation:%v, want all false",
			g.SeedPending(), g.SeedStateAuthoritative(), g.SeedActivationPending())
	}
	if got, ok := g.SeedAppliedIndex(); !ok || got != 9 {
		t.Fatalf("phase 3 SeedAppliedIndex = %d, %v; want 9, true", got, ok)
	}
	if seeded, err := g.ValidateSeedState(9, "system", seed.Envelope); err != nil || !seeded {
		t.Fatalf("phase 3 ValidateSeedState = %v, %v", seeded, err)
	}
	if seeded, err := g.ValidateSeedState(9, "system", []byte(`{"state":"wrong"}`)); !seeded || !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("phase 3 tampered ValidateSeedState = %v, %v; want true, ErrCheckpointGroupCorrupt", seeded, err)
	}
}
