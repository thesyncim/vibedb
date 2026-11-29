package replicatedstate

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

func newWALBackedBatchFixture(
	t testing.TB,
	checkpointEvery uint64,
) normalBatchFixture {
	t.Helper()
	dir := t.TempDir()
	openCollection := func(name string, options durable.Options) CollectionTarget {
		file, err := os.OpenFile(
			filepath.Join(dir, name+".vdb"),
			os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}
	retryWindow := uint16(8)
	systemDocuments := 32
	systemOptions := durable.Options{
		Durability:        durable.DurabilityBufferedVisible,
		OpaqueValues:      true,
		MaxBatchDocuments: systemDocuments,
	}
	userOptions := durable.Options{
		Durability:        durable.DurabilityBufferedVisible,
		MaxBatchDocuments: 64,
	}
	system := openCollection("system", systemOptions)
	system = systemTargetOf(system.Collection)
	user := openCollection("user", userOptions)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	members := []durable.NamedCollection{
		{Name: systemCollectionName, Collection: system.Collection},
		{Name: "docs", Collection: user.Collection},
	}
	group, err := durable.NewCheckpointGroup(
		log, members, durable.CheckpointGroupOptions{
			CheckpointEvery: checkpointEvery,
			WALBacked:       true,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })

	binding := testBinding()
	bootstrap := testBootstrap()
	options := Options{
		TxnLimits: durable.TxnLimits{
			MaxCollections: 2,
			MaxDocuments:   128,
			MaxBytes:       64 << 20,
		},
		MaxSessions:     128,
		RetryWindow:     retryWindow,
		CheckpointGroup: group,
	}
	machine, err := Open(
		binding, bootstrap, system,
		UserCollection{Name: "docs", Target: user}, log, options,
	)
	if err != nil {
		t.Fatal(err)
	}
	return normalBatchFixture{
		machineFixture: machineFixture{
			machine: machine, binding: binding, bootstrap: bootstrap,
			system: system, user: user, log: log, dir: dir,
		},
		group: group, systemOptions: systemOptions, userOptions: userOptions,
		machineOptions: options,
	}
}

func crashReopenWALBackedFixture(
	t testing.TB,
	f normalBatchFixture,
	checkpointEvery uint64,
) (normalBatchFixture, string) {
	t.Helper()
	dir := t.TempDir()
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		info, infoErr := entry.Info()
		if infoErr != nil {
			t.Fatal(infoErr)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(f.dir, entry.Name()))
		if readErr != nil {
			t.Fatal(readErr)
		}
		if writeErr := os.WriteFile(
			filepath.Join(dir, entry.Name()), data, info.Mode().Perm(),
		); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	openFile := func(name string) *os.File {
		file, openErr := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR, 0)
		if openErr != nil {
			t.Fatal(openErr)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	requests := []durable.TransactionCollectionOpen{
		{File: openFile("system"), Options: f.systemOptions},
		{File: openFile("user"), Options: f.userOptions},
	}
	collections, log, group, err := durable.OpenCollectionsWithWALBackedCheckpointGroup(
		dir, durable.TxnLogOptions{}, requests,
		[]string{systemCollectionName, "docs"},
		durable.CheckpointGroupOptions{CheckpointEvery: checkpointEvery},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, collection := range collections {
		collection := collection
		t.Cleanup(func() { _ = collection.Close() })
	}
	t.Cleanup(func() { _ = log.Close() })
	t.Cleanup(func() { _ = group.Close() })
	system := systemTargetOf(collections[0])
	user := targetOf(collections[1])
	options := f.machineOptions
	options.CheckpointGroup = group
	machine, err := Open(
		f.binding, f.bootstrap, system,
		UserCollection{Name: "docs", Target: user}, log, options,
	)
	if err != nil {
		t.Fatal(err)
	}
	return normalBatchFixture{
		machineFixture: machineFixture{
			machine: machine, binding: f.binding, bootstrap: f.bootstrap,
			system: system, user: user, log: log, dir: dir,
		},
		group: group, systemOptions: f.systemOptions, userOptions: f.userOptions,
		machineOptions: options,
	}, dir
}

func TestReplicatedStateWALBackedCrashAndRaftReplay(t *testing.T) {
	f := newWALBackedBatchFixture(t, 4096)

	// Verify zero .rjournal and zero txn.vtm files on disk.
	dirEntries, err := os.ReadDir(f.dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, entry := range dirEntries {
		name := entry.Name()
		if strings.HasSuffix(name, ".rjournal") || name == "txn.vtm" || name == "checkpoint.vgc" {
			t.Fatalf("unexpected legacy sidecar in WAL-backed replicatedstate dir: %s", name)
		}
	}

	// Install static bootstrap at Applied=1 and open 4 sessions (Applied=2..5), then checkpoint at 5.
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatalf("InstallSnapshot(bootstrap): %v", err)
	}
	sessions := openDistinctBatchSessions(t, f.machine, f.binding, 2, 4)
	if err := f.group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(5): %v", err)
	}
	if got := f.machine.CheckpointAppliedIndex(); got != 5 {
		t.Fatalf("CheckpointAppliedIndex = %d, want 5", got)
	}

	// Build a deterministic Raft WAL of committed normal entries starting at index 6.
	var wal []raftmodel.NormalApply
	nextIndex := uint64(6)
	ordinal := uint64(1)

	applyWave := func(waves int) raftmodel.Publication {
		t.Helper()
		var lastPub raftmodel.Publication
		for w := 0; w < waves; w++ {
			commands := make([][]byte, len(sessions))
			for s := range sessions {
				cmd := commandValue(f.binding, ordinal)
				cmd.ClientID = sessions[s].ClientID
				cmd.ClientEpoch = sessions[s].ClientEpoch
				key := fmt.Sprintf("k-%02d-%02d", s, w%8)
				val := fmt.Sprintf(`{"s":%d,"seq":%d,"w":%d}`, s, ordinal, w)
				cmd.Batches[0].Mutations = []replication.Mutation{
					{Kind: replication.MutationPut, Key: []byte(key), Value: []byte(val)},
				}
				commands[s] = encodeCommand(t, cmd)
			}
			batch := normalBatchEntries(nextIndex, commands...)
			wal = append(wal, batch...)
			nextIndex += uint64(len(batch))
			ordinal++
			n, pub, applyErr := f.machine.ApplyNormalBatch(batch, normalBatchWitnesses(batch))
			if applyErr != nil || n != len(batch) {
				t.Fatalf("ApplyNormalBatch(wave %d): n=%d err=%v", w, n, applyErr)
			}
			lastPub = pub
		}
		return lastPub
	}

	replayAndVerify := func(label string, wantPub raftmodel.Publication, wantCheckpoint uint64) {
		t.Helper()
		reopened, crashDir := crashReopenWALBackedFixture(t, f, 4096)
		if got := reopened.machine.CheckpointAppliedIndex(); got != wantCheckpoint {
			t.Fatalf("%s: reopened CheckpointAppliedIndex = %d, want %d", label, got, wantCheckpoint)
		}
		if got := reopened.machine.publication.Applied; got != wantCheckpoint {
			t.Fatalf("%s: reopened Applied = %d, want %d", label, got, wantCheckpoint)
		}
		// Replay committed Raft WAL entries (CheckpointIndex, Applied] in batches.
		var toReplay []raftmodel.NormalApply
		for _, entry := range wal {
			if entry.Meta.Index > wantCheckpoint {
				toReplay = append(toReplay, entry)
			}
		}
		for len(toReplay) > 0 {
			chunk := toReplay
			if len(chunk) > 4 {
				chunk = chunk[:4]
			}
			n, _, err := reopened.machine.ApplyNormalBatch(chunk, normalBatchWitnesses(chunk))
			if err != nil {
				t.Fatalf("%s: replay ApplyNormalBatch(index=%d): %v", label, chunk[0].Meta.Index, err)
			}
			if n == 0 {
				t.Fatalf("%s: replay made zero progress at index=%d", label, chunk[0].Meta.Index)
			}
			toReplay = toReplay[n:]
		}
		assertPublicationEqual(t, reopened.machine.publication, wantPub)

		// Compare every user key/value bit-for-bit against the pre-crash live machine.
		if reopened.user.Collection.Len() != f.user.Collection.Len() {
			t.Fatalf("%s: user Len = %d, want %d", label, reopened.user.Collection.Len(), f.user.Collection.Len())
		}
		if err := f.user.Collection.RangeRawCurrent(func(key, wantVal []byte) error {
			gotVal, ok, getErr := reopened.user.Collection.AppendRaw(nil, key)
			if getErr != nil || !ok || !bytes.Equal(gotVal, wantVal) {
				return fmt.Errorf("key %q: got (%q, %v, %v), want %q", key, gotVal, ok, getErr, wantVal)
			}
			return nil
		}); err != nil {
			t.Fatalf("%s: user collection divergence: %v", label, err)
		}

		// Checkpoint replayed machine and run durable.Verify on both files.
		if err := reopened.group.Checkpoint(); err != nil {
			t.Fatalf("%s: replayed Checkpoint: %v", label, err)
		}
		for _, name := range []string{"system.vdb", "user.vdb"} {
			vf, err := os.Open(filepath.Join(crashDir, name))
			if err != nil {
				t.Fatalf("%s: open %s for Verify: %v", label, name, err)
			}
			if _, err := durable.Verify(vf); err != nil {
				_ = vf.Close()
				t.Fatalf("%s: durable.Verify(%s): %v", label, name, err)
			}
			_ = vf.Close()
		}
	}

	// Boundary 1: Crash pre-checkpoint (CheckpointIndex=5, Applied=45).
	pub1 := applyWave(10)
	replayAndVerify("pre-checkpoint", pub1, 5)

	// Boundary 2: Checkpoint at 45, apply 15 more waves (60 entries -> Applied=105), crash mid-window.
	if err := f.group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(45): %v", err)
	}
	pub2 := applyWave(15)
	replayAndVerify("mid-window", pub2, pub1.Applied)

	// Boundary 3: Post-checkpoint at 105.
	if err := f.group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(105): %v", err)
	}
	replayAndVerify("post-checkpoint", pub2, pub2.Applied)
}

func TestReplicatedStateWALBackedAdoptBulkSeedOverlaySlotGeometry(t *testing.T) {
	dir := t.TempDir()
	openCollection := func(name string, options durable.Options) CollectionTarget {
		file, err := os.OpenFile(
			filepath.Join(dir, name+".vdb"),
			os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}

	systemOptions := durable.Options{
		Durability:        durable.DurabilitySync,
		OpaqueValues:      true,
		MaxBatchDocuments: 32,
	}
	userOptions := durable.Options{
		Durability:        durable.DurabilitySync,
		MaxBatchDocuments: 64,
	}
	system := systemTargetOf(openCollection("system", systemOptions).Collection)
	user := openCollection("user", userOptions)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })

	members := []durable.NamedCollection{
		{Name: systemCollectionName, Collection: system.Collection},
		{Name: "docs", Collection: user.Collection},
	}
	group, err := durable.NewCheckpointGroup(
		log, members, durable.CheckpointGroupOptions{
			WALBacked:              true,
			WALBackedAdoptExisting: true,
			OverlaySlotGeometry:    true,
		},
	)
	if err != nil {
		t.Fatalf("NewCheckpointGroup(WALBackedAdoptExisting): %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })

	binding := testBinding()
	bootstrap := testBootstrap()
	machineOpts := Options{
		TxnLimits: durable.TxnLimits{
			MaxCollections: 2,
			MaxDocuments:   256,
			MaxBytes:       64 << 20,
		},
		MaxSessions:     128,
		RetryWindow:     8,
		CheckpointGroup: group,
	}
	machine, err := Open(
		binding, bootstrap, system,
		UserCollection{Name: "docs", Target: user}, log, machineOpts,
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot(bootstrap): %v", err)
	}
	sessions := openDistinctBatchSessions(t, machine, binding, 2, 1)

	nextIndex := uint64(3)
	ordinal := uint64(1)
	const totalRows = 1024
	const batchSize = 64
	for start := 0; start < totalRows; start += batchSize {
		muts := make([]replication.Mutation, 0, batchSize)
		for id := start; id < start+batchSize; id++ {
			key := fmt.Sprintf("row/%08d", id)
			val := fmt.Sprintf(`{"id":%d,"payload":"%s"}`, id, strings.Repeat("a", 96))
			muts = append(muts, replication.Mutation{
				Kind:  replication.MutationPut,
				Key:   []byte(key),
				Value: []byte(val),
			})
		}
		cmd := commandValue(binding, ordinal)
		cmd.ClientID = sessions[0].ClientID
		cmd.ClientEpoch = sessions[0].ClientEpoch
		cmd.Batches[0].Mutations = muts
		batch := normalBatchEntries(nextIndex, encodeCommand(t, cmd))
		nextIndex++
		ordinal++
		n, _, applyErr := machine.ApplyNormalBatch(batch, normalBatchWitnesses(batch))
		if applyErr != nil || n != 1 {
			t.Fatalf("seed ApplyNormalBatch(rows=[%d,%d)): n=%d err=%v", start, start+batchSize, n, applyErr)
		}
	}
	if got := user.Collection.Len(); got != totalRows {
		t.Fatalf("user.Len() = %d, want %d", got, totalRows)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("group.Checkpoint: %v", err)
	}
	for _, name := range []string{"system.vdb", "user.vdb"} {
		vf, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("open %s for Verify: %v", name, err)
		}
		if _, err := durable.Verify(vf); err != nil {
			_ = vf.Close()
			t.Fatalf("durable.Verify(%s): %v", name, err)
		}
		_ = vf.Close()
	}
}

func BenchmarkReplicatedStateApplyNormalBatch_JournalVsWALBacked(b *testing.B) {
	runBench := func(b *testing.B, walBacked bool) {
		var f normalBatchFixture
		if walBacked {
			f = newWALBackedBatchFixture(b, 4096)
		} else {
			f = newNormalBatchFixtureWithOptions(
				b,
				durable.Options{
					Durability:        durable.DurabilitySync,
					MaxBatchDocuments: 64,
				},
				8,
				32,
			)
		}
		if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
			b.Fatalf("InstallSnapshot: %v", err)
		}
		sessions := openDistinctBatchSessions(b, f.machine, f.binding, 2, 4)
		nextIndex := uint64(6)

		// Seed 64 existing keys so benchmark measures update_existing hot path.
		ordinal := uint64(1)
		for k := 0; k < 16; k++ {
			commands := make([][]byte, 4)
			for s := range sessions {
				cmd := commandValue(f.binding, ordinal)
				cmd.ClientID = sessions[s].ClientID
				cmd.ClientEpoch = sessions[s].ClientEpoch
				key := fmt.Sprintf("bench-key-%02d-%02d", s, k)
				val := fmt.Sprintf(`{"counter":0,"name":"row","s":%d}`, s)
				cmd.Batches[0].Mutations = []replication.Mutation{
					{Kind: replication.MutationPut, Key: []byte(key), Value: []byte(val)},
				}
				commands[s] = encodeCommand(b, cmd)
			}
			batch := normalBatchEntries(nextIndex, commands...)
			nextIndex += 4
			ordinal++
			if n, _, err := f.machine.ApplyNormalBatch(batch, normalBatchWitnesses(batch)); err != nil || n != 4 {
				b.Fatalf("seed ApplyNormalBatch: n=%d err=%v", n, err)
			}
		}
		if err := f.group.Checkpoint(); err != nil {
			b.Fatalf("seed Checkpoint: %v", err)
		}

		witnesses := make([][32]byte, 4)
		latencies := make([]time.Duration, 0, b.N)
		commands := make([][]byte, 4)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			slot := i % 16
			for s := range sessions {
				cmd := commandValue(f.binding, ordinal)
				cmd.ClientID = sessions[s].ClientID
				cmd.ClientEpoch = sessions[s].ClientEpoch
				key := fmt.Sprintf("bench-key-%02d-%02d", s, slot)
				val := fmt.Sprintf(`{"counter":%d,"name":"row","s":%d}`, i+1, s)
				cmd.Batches[0].Mutations = []replication.Mutation{
					{Kind: replication.MutationPut, Key: []byte(key), Value: []byte(val)},
				}
				commands[s] = encodeCommand(b, cmd)
			}
			batch := normalBatchEntries(nextIndex, commands...)
			nextIndex += 4
			ordinal++
			start := time.Now()
			n, _, err := f.machine.ApplyNormalBatch(batch, witnesses)
			if err != nil || n != 4 {
				b.Fatalf("ApplyNormalBatch(%d): n=%d err=%v", i, n, err)
			}
			latencies = append(latencies, time.Since(start))
		}
		b.StopTimer()
		if len(latencies) > 0 {
			slices.Sort(latencies)
			p50 := latencies[len(latencies)/2]
			p99 := latencies[(len(latencies)*99)/100]
			b.ReportMetric(float64(p50.Nanoseconds())/1e3, "p50_us")
			b.ReportMetric(float64(p99.Nanoseconds())/1e3, "p99_us")
		}
	}

	b.Run("JournalBacked", func(b *testing.B) { runBench(b, false) })
	b.Run("WALBacked", func(b *testing.B) { runBench(b, true) })
}
