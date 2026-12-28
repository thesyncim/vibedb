package distributedtxn

import "testing"

func TestInteractiveReadIntoOwnership(t *testing.T) {
	ctx := t.Context()
	coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	key := []byte("key")
	var dst [32]byte
	for i := range 2 {
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := tx.Put(ctx, 1, key, []byte("value")); err != nil {
				t.Fatal(err)
			}
		}
		got, found, err := tx.ReadInto(ctx, 1, key, dst[:])
		if !found || err != nil || string(got) != "value" || &got[0] != &dst[0] {
			t.Fatalf("pass %d: %q, found=%v err=%v", i, got, found, err)
		}
		got[0] = 'x'
		again, found, err := tx.Read(ctx, 1, key)
		if !found || err != nil || string(again) != "value" {
			t.Fatalf("read buffer aliased transaction: %q, found=%v err=%v", again, found, err)
		}
		if i == 0 {
			if _, err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		} else if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInteractiveScanScratch(t *testing.T) {
	ctx := t.Context()
	coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"abc", "abd", "zzz"} {
		if err := tx.Put(ctx, 1, []byte(key), []byte(key+"!")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := tx.Put(ctx, 1, []byte("abd"), []byte("own")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 1, []byte("abe"), []byte("last")); err != nil {
		t.Fatal(err)
	}
	var scratch ScanScratch
	for range 3 {
		var c ScanCursor
		keys, done, err := tx.ScanPrefixPage(ctx, 1, []byte("ab"), &c, 10, &scratch)
		if err != nil || !done || len(keys) != 3 || string(keys[0]) != "abc" || string(keys[1]) != "abd" || string(keys[2]) != "abe" {
			t.Fatalf("keys %q, err %v", keys, err)
		}
		for _, n := range []int{3, 1, 2, 3} {
			vals, ok, err := tx.ReadBatchInto(ctx, 1, keys[:n], &scratch)
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range []string{"abc!", "own", "last"}[:n] {
				if !ok[i] || string(vals[i]) != want {
					t.Fatalf("got %q, want %s", vals[i], want)
				}
				vals[i][0] = 'x'
			}
		}
		scratch.Reset()
	}
	scratch.keyArena = make([]byte, 0, 1<<17)
	scratch.Reset()
	if scratch.keyArena != nil {
		t.Fatal("retained oversized key storage")
	}
}

func TestScanScratchResetBounded(t *testing.T) {
	keyRef := []byte("k")
	valRef := []byte("v")
	remRef := []byte("r")
	keys := [][]byte{keyRef}
	values := [][]byte{valRef}
	remoteKeys := [][]byte{remRef}
	s := ScanScratch{
		keys:       keys,
		values:     values,
		remoteKeys: remoteKeys,
		remoteIdx:  make([]int, 2, 16),
		found:      make([]bool, 2, 16),
		keyArena:   make([]byte, 4, 32),
		valueArena: make([]byte, 4, 128),
		paged:      true,
		covered:    true,
		pageGroup:  7,
		fence:      3,
	}
	s.ResetBounded(128)
	if keys[0] != nil || values[0] != nil || remoteKeys[0] != nil {
		t.Fatal("retained borrowed slice reference")
	}
	if s.paged || s.covered || s.pageGroup != 0 || s.fence != 0 {
		t.Fatal("did not clear page metadata")
	}
	if cap(s.keyArena) != 32 || cap(s.remoteIdx) != 16 || cap(s.found) != 16 {
		t.Fatal("dropped warm buffers within bounds")
	}
	if s.valueArena != nil {
		t.Fatal("retained oversized valueArena")
	}
	if cap(s.keys) != 1 || cap(s.values) != 1 || cap(s.remoteKeys) != 1 {
		t.Fatal("dropped warm key/value slices within bounds")
	}
	s.ResetBounded(23)
	if s.keys != nil || s.values != nil || s.remoteKeys != nil || s.keyArena != nil {
		t.Fatal("did not drop buffers above tightened bound")
	}
}
