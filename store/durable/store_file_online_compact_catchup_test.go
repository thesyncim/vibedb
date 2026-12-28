package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestCompactOnlineReclaimsApparentFileSize(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-compact-tail-shrink-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	opts := testBatchOptions(64)
	opts.ResidentBytes = 32 << 20
	opts.MaxRetiredExtents = 1 << 16
	opts.InlineValueBytes = 512
	c, err := Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}

	// Populate >600 KiB of data, then overwrite/churn to grow the file.
	pad := bytes.Repeat([]byte("a"), 1500)
	for i := 0; i < 600; i++ {
		key := []byte("row-" + string([]byte{
			byte('0' + (i/100)%10),
			byte('0' + (i/10)%10),
			byte('0' + i%10),
		}))
		val := append(append([]byte(`{"pad":"`), pad...), `"}`...)
		if _, err := c.Put(key, val); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	report, err := c.CompactOnline()
	if err != nil {
		t.Fatalf("CompactOnline: %v", err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	// Without post-retirement tail reclamation, apparent file size stays at
	// SourceFileEnd + StagingAllocatedBytes + list staging (>= 2x + 1-4 MiB).
	// Post-retirement tail reclaim must truncate the freed staging/tail space.
	unreclaimedUpper := report.SourceFileEnd + report.StagingAllocatedBytes
	if uint64(info.Size()) >= unreclaimedUpper {
		t.Fatalf("CompactOnline did not reclaim apparent file size: size=%d unreclaimedUpper=%d (source=%d staging=%d)",
			info.Size(), unreclaimedUpper, report.SourceFileEnd, report.StagingAllocatedBytes)
	}
	t.Logf("CompactOnline reclaimed tail: source=%d staging=%d finalSize=%d",
		report.SourceFileEnd, report.StagingAllocatedBytes, info.Size())

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if verified, vErr := Verify(file); vErr != nil || !verified.OK() {
		t.Fatalf("Verify after CompactOnline tail reclaim: report=%+v err=%v", verified, vErr)
	}
}

func TestCompactOnlineDirtyLeafCatchupAvoidsStarvation(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-compact-catchup-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	opts := testBatchOptions(64)
	opts.ResidentBytes = 32 << 20
	opts.MaxRetiredExtents = 1 << 16
	opts.InlineValueBytes = 256
	c, err := Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}

	want := make(map[string][]byte, 250)
	for i := 0; i < 200; i++ {
		k := []byte("key-" + string([]byte{
			byte('0' + (i/1000)%10),
			byte('0' + (i/100)%10),
			byte('0' + (i/10)%10),
			byte('0' + i%10),
		}))
		// Seed a 200-row catalog-rooted table with leaf headroom so
		// concurrent foreground mutations modify leaves without triggering a
		// topology split.
		v := []byte(`{"gen":1,"k":"` + string(k) + `","pad":"` + string(bytes.Repeat([]byte{byte('a' + i%26), byte('0' + (i/7)%10)}, 24)) + `"}`)
		if _, err := c.Put(k, v); err != nil {
			t.Fatal(err)
		}
		want[string(k)] = append([]byte(nil), v...)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// Inject foreground single-leaf updates (inline replace, overflow replace,
	// new insert, and delete) after buildOnlineCompactionGenerationStage finishes
	// and before compactOnlineAttempt takes the final writer lock.
	injected := false
	savedHook := onlineCompactionAfterStageBuildHook
	onlineCompactionAfterStageBuildHook = func() {
		if injected {
			return
		}
		injected = true
		updatedVal := []byte(`{"gen":2,"v":"caught-up-inline"}`)
		if _, err := c.Put([]byte("key-0010"), updatedVal); err != nil {
			t.Errorf("concurrent update Put: %v", err)
			return
		}
		want["key-0010"] = updatedVal

		overflowVal := append(append([]byte(`{"gen":2,"pad":"`), bytes.Repeat([]byte("q"), 1024)...), `"}`...)
		if _, err := c.Put([]byte("key-0100"), overflowVal); err != nil {
			t.Errorf("concurrent overflow Put: %v", err)
			return
		}
		want["key-0100"] = overflowVal

		insertedVal := []byte(`{"gen":2,"v":"caught-up-new"}`)
		if _, err := c.Put([]byte("key-0050-new"), insertedVal); err != nil {
			t.Errorf("concurrent insert Put: %v", err)
			return
		}
		want["key-0050-new"] = insertedVal

		if _, err := c.Delete([]byte("key-0180")); err != nil {
			t.Errorf("concurrent Delete: %v", err)
			return
		}
		delete(want, "key-0180")
	}
	defer func() { onlineCompactionAfterStageBuildHook = savedHook }()

	report, err := c.CompactOnline()
	if err != nil {
		t.Fatalf("CompactOnline with concurrent dirty-leaf mutations: %v", err)
	}
	if !injected {
		t.Fatal("after-stage-build hook did not fire")
	}
	if report.Attempts != 1 {
		t.Fatalf("CompactOnline attempts = %d, want 1 (dirty-leaf catchup should avoid retry/starvation)", report.Attempts)
	}
	if report.Documents != uint64(len(want)) {
		t.Fatalf("report.Documents = %d, want %d", report.Documents, len(want))
	}

	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string][]byte, len(want))
	if err := snap.RangeRaw(func(k, v []byte) error {
		got[string(k)] = append([]byte(nil), v...)
		return nil
	}); err != nil {
		_ = snap.Close()
		t.Fatal(err)
	}
	_ = snap.Close()
	if len(got) != len(want) {
		t.Fatalf("post-catchup rows=%d want=%d", len(got), len(want))
	}
	for k, wv := range want {
		if !bytes.Equal(got[k], wv) {
			t.Fatalf("key %q mismatch after catchup: got=%q want=%q", k, got[k], wv)
		}
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if verified, vErr := Verify(file); vErr != nil || !verified.OK() {
		t.Fatalf("Verify after dirty-leaf catchup: report=%+v err=%v", verified, vErr)
	}

	reopened, err := Open(file, Options{})
	if err != nil {
		t.Fatalf("Open after dirty-leaf catchup: %v", err)
	}
	defer reopened.Close()
	snap2, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	got2 := make(map[string][]byte, len(want))
	if err := snap2.RangeRaw(func(k, v []byte) error {
		got2[string(k)] = append([]byte(nil), v...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got2) != len(want) {
		t.Fatalf("reopened rows=%d want=%d", len(got2), len(want))
	}
	for k, wv := range want {
		if !bytes.Equal(got2[k], wv) {
			t.Fatalf("reopened key %q mismatch: got=%q want=%q", k, got2[k], wv)
		}
	}
}

func TestCompactOnlineClearsObserverOnError(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-compact-observer-leak-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	opts := testBatchOptions(64)
	opts.ResidentBytes = 32 << 20
	opts.MaxRetiredExtents = 1 << 16
	c, err := Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	for i := range 64 {
		k := fmt.Appendf(nil, "k-%04d", i)
		v := fmt.Appendf(nil, `{"i":%d}`, i)
		if _, err := c.Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// Poison the table right after stage build so settleOnlineMigrationBaseLocked
	// fails before the explicit observer-clear line. CompactOnline must still
	// clear onlineMigrationDirty and onlineMigrationObserver without panicking.
	savedHook := onlineCompactionAfterStageBuildHook
	injected := false
	onlineCompactionAfterStageBuildHook = func() {
		if injected {
			return
		}
		injected = true
		_ = c.poisonJournal(errors.New("injected settle failure"))
	}
	defer func() { onlineCompactionAfterStageBuildHook = savedHook }()

	if _, err := c.CompactOnline(); err == nil {
		t.Fatal("expected CompactOnline error after injected persistence failure")
	}
	if !injected {
		t.Fatal("hook did not fire")
	}
	if c.onlineMigrationDirty != nil || c.onlineMigrationObserver != nil {
		t.Fatalf("online migration observer leaked after error: dirty=%v observer=%v",
			c.onlineMigrationDirty != nil, c.onlineMigrationObserver != nil)
	}
}
