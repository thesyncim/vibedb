package raftstore

import (
	"errors"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestPersistGroupDurableWriteDoesNotBlockRaftReads holds a Ready group's
// durable write on the disk and proves that the owner lane's Raft storage
// reads still answer from the committed image, that a mutator waits for the
// write, and that the group publishes once the disk returns.
func TestPersistGroupDurableWriteDoesNotBlockRaftReads(t *testing.T) {
	_, store, _ := createTestStore(t)
	incarnation, err := store.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PersistGroup([]raftmodel.PersistBatch{{
		NodeIncarnation: incarnation, ReadyID: 1, HardState: hard(2, 2),
		Entries: []*pb.Entry{entry(2, 2, "committed")}, MustSync: true,
	}}); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	block := func(write func() error) error {
		close(entered)
		<-release
		return write()
	}
	originalDurable := store.options.ops.durableWriteAt
	originalWrite := store.options.ops.writeAt
	originalBarrier := store.options.ops.recordBarrier
	if originalDurable != nil {
		store.options.ops.durableWriteAt = func(file *os.File, data []byte, offset int64) (n int, err error) {
			err = block(func() error { n, err = originalDurable(file, data, offset); return err })
			return n, err
		}
	} else {
		store.options.ops.recordBarrier = func(file *os.File) error {
			return block(func() error {
				if originalBarrier != nil {
					return originalBarrier(file)
				}
				return file.Sync()
			})
		}
	}
	defer func() {
		store.options.ops.durableWriteAt = originalDurable
		store.options.ops.writeAt = originalWrite
		store.options.ops.recordBarrier = originalBarrier
	}()
	persisted := make(chan error, 1)
	go func() {
		persisted <- store.PersistGroup([]raftmodel.PersistBatch{{
			NodeIncarnation: incarnation, ReadyID: 2, HardState: hard(2, 2),
			Entries: []*pb.Entry{entry(3, 2, "in-flight")}, MustSync: true,
		}})
	}()
	select {
	case <-entered:
	case err := <-persisted:
		t.Fatalf("PersistGroup returned without reaching the disk: %v", err)
	}
	// The write is parked on the disk. Raft reads see exactly the committed
	// image: the in-flight entry is not visible yet.
	if last, err := store.LastIndex(); err != nil || last != 2 {
		t.Fatalf("LastIndex during write = %d, %v", last, err)
	}
	if first, err := store.FirstIndex(); err != nil || first == 0 {
		t.Fatalf("FirstIndex during write = %d, %v", first, err)
	}
	if term, err := store.Term(2); err != nil || term != 2 {
		t.Fatalf("Term during write = %d, %v", term, err)
	}
	if entries, err := store.Entries(2, 3, 1<<20); err != nil || len(entries) != 1 {
		t.Fatalf("Entries during write = %v, %v", entries, err)
	}
	mutated := make(chan error, 1)
	go func() { mutated <- store.Close() }()
	select {
	case err := <-mutated:
		t.Fatalf("Close ran during an in-flight durable write: %v", err)
	default:
	}
	close(release)
	if err := <-persisted; err != nil {
		t.Fatalf("PersistGroup: %v", err)
	}
	if err := <-mutated; err != nil && !errors.Is(err, ErrClosed) {
		t.Fatalf("Close after write: %v", err)
	}
}
