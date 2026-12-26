package durable

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func readAll(t testing.TB, scan func(func(key, value []byte) error) error) map[string]string {
	t.Helper()
	rows := make(map[string]string)
	if err := scan(func(key, value []byte) error {
		rows[string(key)] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return rows
}

// Held rows show to the next writer at once and to readers only after a sync,
// through folds, splits, deletes and writes that are not held.
func TestHeldWritesShowAfterSync(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 9))
	rows := make(map[string]string)
	for at := range 600 {
		rows[liveSnapshotKey(at)] = liveSnapshotDoc(97*at+1, at%20, 0)
	}
	table := liveSnapshotTable(t, DurabilitySync, rows)
	latest := maps.Clone(rows)
	type heldState struct {
		ack  WriteAck
		rows map[string]string
	}
	var held []heldState
	waited := 0
	settle := func() {
		for _, i := range rng.Perm(len(held)) {
			if held[i].ack.Pending() {
				waited++
			}
			if err := held[i].ack.Wait(); err != nil {
				t.Error(err)
			}
		}
		held, rows = held[:0], latest
	}
	defer settle()
	// visible is what readers must see: a fold may have synced some writes.
	visible := func() map[string]string {
		for i := len(held) - 1; i >= 0; i-- {
			if !held[i].ack.Pending() {
				return held[i].rows
			}
		}
		return rows
	}
	for round := range 1500 {
		latest = maps.Clone(latest)
		at := rng.IntN(900)
		key, doc := liveSnapshotKey(at), liveSnapshotDoc(97*at+1, rng.IntN(20), round)
		hold := rng.IntN(5) != 0
		if hold {
			table.HoldAcks()
		}
		var err error
		switch rng.IntN(6) {
		case 0, 1:
			_, err = table.Put([]byte(key), []byte(doc))
			latest[key] = doc
		case 2:
			_, err = table.Delete([]byte(key))
			delete(latest, key)
		default:
			err = table.Update(func(batch *WriteBatch) error {
				for i := range 1 + rng.IntN(6) {
					key, doc := liveSnapshotKey(at+i), liveSnapshotDoc(97*(at+i)+1, rng.IntN(20), round)
					latest[key] = doc
					if err := batch.Put([]byte(key), []byte(doc)); err != nil {
						return err
					}
				}
				return nil
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		if hold {
			held = append(held, heldState{table.TakeAck(), latest})
		} else {
			for i := range held {
				if held[i].ack.Pending() {
					t.Fatal("a durable write did not sync the held ones")
				}
			}
			settle()
		}
		probe := liveSnapshotKey(at)
		got, found, err := table.AppendRaw(nil, []byte(probe))
		if want, ok := visible()[probe]; err != nil || found != ok || string(got) != want {
			t.Fatalf("round %d: %s reads %.40q %v %v, want %.40q", round, probe, got, found, err, want)
		}
		newest, found, err := table.LatestAppendDocument(nil, []byte(probe))
		if want, ok := latest[probe]; err != nil || found != ok || string(newest) != want {
			t.Fatalf("round %d: %s is %.40q %v, want %.40q", round, probe, newest, err, want)
		}
		if exists, err := table.LatestContainsKey([]byte(probe)); err != nil || exists != found {
			t.Fatalf("round %d: %s exists %v %v", round, probe, exists, err)
		}
		if round%20 == 0 {
			var s Snapshot
			for _, view := range []struct {
				name string
				take func(*Snapshot) error
				want map[string]string
			}{{"live", table.SnapshotLiveInto, visible()}, {"latest", table.SnapshotLatestInto, latest}} {
				if err := view.take(&s); err != nil {
					t.Fatal(err)
				}
				if !maps.Equal(readAll(t, s.RangeRaw), view.want) {
					t.Fatalf("round %d: the %s snapshot differs", round, view.name)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if len(held) > rng.IntN(40) {
			settle()
		}
	}
	settle()
	if !maps.Equal(readAll(t, table.RangeRawCurrent), latest) {
		t.Fatal("the table differs")
	}
	if waited < 30 {
		t.Fatalf("only %d writes had to wait for a sync", waited)
	}
}

// Writers that serialize only their writes share syncs, and each reads its own
// row back once it was acknowledged.
func TestHeldWritersShareSyncs(t *testing.T) {
	table := liveSnapshotTable(t, DurabilitySync, map[string]string{"a": liveSnapshotDoc(1, 1, 0)})
	var writers sync.Mutex
	var wg sync.WaitGroup
	const clients, writes = 8, 150
	failures := make(chan error, clients)
	for client := range clients {
		wg.Go(func() {
			for i := range writes {
				key, doc := []byte(fmt.Sprintf("c%d-%03d", client, i%50)), []byte(liveSnapshotDoc(97*i+1, client, i))
				writers.Lock()
				table.HoldAcks()
				_, err := table.Put(key, doc)
				ack := table.TakeAck()
				writers.Unlock()
				if err == nil {
					err = ack.Wait()
				}
				if err == nil {
					var got []byte
					if got, _, err = table.AppendRaw(nil, key); err == nil && !slices.Equal(got, doc) {
						err = fmt.Errorf("client %d reads %.40q after writing %.40q", client, got, doc)
					}
				}
				if err != nil {
					failures <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	if got := table.Len(); got != 1+clients*50 {
		t.Fatalf("%d rows", got)
	}
}

// A copy fed from the journal gets each held row, after its sync.
func TestHeldWritesReachImage(t *testing.T) {
	log, err := NewTxnLog(t.TempDir(), TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	table := liveSnapshotTable(t, DurabilitySync, map[string]string{liveSnapshotKey(0): liveSnapshotDoc(1, 0, 0)})
	hold := func(at int) WriteAck {
		table.HoldAcks()
		_, err := table.Put([]byte(liveSnapshotKey(at)), []byte(liveSnapshotDoc(97*at+1, 1, 0)))
		ack := table.TakeAck()
		if err != nil {
			t.Fatal(err)
		}
		if !ack.Pending() {
			t.Fatal("the write was not held")
		}
		return ack
	}
	if err := hold(1).Wait(); err != nil {
		t.Fatal(err)
	}
	pos := table.ImagePosition()
	var delta storeio.ImageDelta
	read := func(pending bool, ack WriteAck) {
		t.Helper()
		next, raw, err := log.ReadImageCommit(table, "t", pos, &delta)
		if err != nil || len(raw) == 0 || next.Generation != pos.Generation+1 {
			t.Fatal(next.Generation, len(raw), err)
		}
		if ack.Pending() != pending {
			t.Fatal("pending:", !pending)
		}
		pos = next
	}
	first := hold(2)
	read(false, first)
	second := hold(3)
	if err := second.Wait(); err != nil {
		t.Fatal(err)
	}
	third := hold(4)
	read(true, third) // the row of second needs no further sync
	if err := log.WithJournalCut(t.Context(), []*Table{table}, func(*storeio.TxnMarker) error {
		if got, want := table.Generation(), table.ImagePosition().Generation; got != want {
			t.Fatalf("readers are at %d, the journal at %d", got, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	read(false, third)
	if err := first.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := third.Wait(); err != nil {
		t.Fatal(err)
	}
}

// A sync shows held rows in two steps. A reader that runs out of attempts in
// between waits for the second one.
func TestReadsWaitForHeldWritesToShow(t *testing.T) {
	table := liveSnapshotTable(t, DurabilitySync, map[string]string{"a": `{"v":1}`})
	previous := liveReadLeasedPinnedHook
	t.Cleanup(func() { liveReadLeasedPinnedHook = previous })
	for _, contains := range []bool{false, true} {
		table.HoldAcks()
		if _, err := table.Put([]byte("a"), []byte(`{"v":2}`)); err != nil {
			t.Fatal(err)
		}
		ack := table.TakeAck()
		if !ack.Pending() {
			t.Fatal("the write was not held")
		}
		last := make(chan struct{})
		liveReadLeasedPinnedHook = func(attempt int) {
			if attempt == liveReadSupersededRetries {
				close(last)
			}
		}
		read := make(chan error, 1)
		table.journalGroup.mu.Lock()
		cut := table.writerCut.Load()
		table.primaryRouter.Load().AdvanceGeneration(fileLogicalCutGeneration(cut))
		go func() {
			var found bool
			var err error
			if contains {
				found, err = table.ContainsKey([]byte("a"))
			} else {
				_, found, err = table.AppendRaw(nil, []byte("a"))
			}
			if err == nil && !found {
				err = fmt.Errorf("the row is missing")
			}
			read <- err
		}()
		<-last
		select {
		case err := <-read:
			t.Errorf("read between the steps: %v", err)
			read <- nil
		case <-time.After(20 * time.Millisecond):
		}
		table.logicalCut.Store(cut)
		table.journalGroup.mu.Unlock()
		if err := <-read; err != nil {
			t.Error(err)
		}
		if err := ack.Wait(); err != nil {
			t.Fatal(err)
		}
	}
}
