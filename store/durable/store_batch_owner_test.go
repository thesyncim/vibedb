package durable

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func requireClosedWriteBatch(t *testing.T, batch *WriteBatch) {
	t.Helper()
	if batch == nil {
		t.Fatal("missing retained WriteBatch")
	}
	if got := batch.Len(); got != 0 {
		t.Fatalf("closed WriteBatch.Len() = %d, want 0", got)
	}
	if err := batch.Put([]byte("late"), []byte(`{"v":9}`)); !errors.Is(err, ErrBatchClosed) {
		t.Fatalf("closed WriteBatch.Put = %v, want ErrBatchClosed", err)
	}
	if err := batch.Delete([]byte("late")); !errors.Is(err, ErrBatchClosed) {
		t.Fatalf("closed WriteBatch.Delete = %v, want ErrBatchClosed", err)
	}
}

func requireClosedDatabaseBatch(
	t *testing.T,
	batch *DatabaseBatch,
	collection *Table,
) {
	t.Helper()
	if batch == nil {
		t.Fatal("missing retained DatabaseBatch")
	}
	if _, err := batch.Table("user"); !errors.Is(err, ErrTxnTable) {
		t.Fatalf("closed DatabaseBatch.Table = %v, want ErrTxnTable", err)
	}
	if _, err := batch.TableHandle(collection); !errors.Is(err, ErrTxnTable) {
		t.Fatalf("closed DatabaseBatch.TableHandle = %v, want ErrTxnTable", err)
	}
}

func newBatchOwnerCheckpointGroupTestStore(
	t testing.TB, maxBatchDocuments int,
) ([]NamedTable, *CheckpointGroup) {
	t.Helper()
	dir := t.TempDir()
	options := txnTestOptions()
	options.MaxBatchDocuments = maxBatchDocuments
	members := []NamedTable{
		openTxnNamedTable(t, dir, "system", options),
		openTxnNamedTable(t, dir, "user", options),
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery: 8,
	})
	if err != nil {
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })
	return members, group
}

func TestTableUpdateBatchOwnerCannotBeReused(t *testing.T) {
	collection, _ := openBatchTable(t, testBatchOptions(8))
	var retained *WriteBatch
	var retainedCopy *WriteBatch
	if err := collection.Update(func(batch *WriteBatch) error {
		retained = batch
		copy := *batch
		retainedCopy = &copy
		if err := batch.Put([]byte("k"), []byte(`{"v":1}`)); err != nil {
			return err
		}
		if got := retainedCopy.Len(); got != 0 {
			t.Fatalf("shallow copy Len() = %d during owner callback, want 0", got)
		}
		if err := retainedCopy.Put([]byte("copy"), []byte(`{"v":1}`)); !errors.Is(err, ErrBatchClosed) {
			t.Fatalf("shallow copy Put = %v, want ErrBatchClosed", err)
		}
		if err := retainedCopy.Delete([]byte("k")); !errors.Is(err, ErrBatchClosed) {
			t.Fatalf("shallow copy Delete = %v, want ErrBatchClosed", err)
		}
		// A rejected shallow copy must not poison the actual callback handle.
		return batch.Put([]byte("k"), []byte(`{"v":2}`))
	}); err != nil {
		t.Fatal(err)
	}
	requireClosedWriteBatch(t, retained)
	requireClosedWriteBatch(t, retainedCopy)

	if err := collection.Update(func(batch *WriteBatch) error {
		if batch == retained {
			t.Fatal("next Update reused the public WriteBatch pointer")
		}
		requireClosedWriteBatch(t, retained)
		requireClosedWriteBatch(t, retainedCopy)
		return batch.Put([]byte("next"), []byte(`{"v":3}`))
	}); err != nil {
		t.Fatal(err)
	}
	if got, found, err := collection.AppendRaw(nil, []byte("k")); err != nil || !found || string(got) != `{"v":2}` {
		t.Fatalf("published k = %q/%v/%v, want v=2", got, found, err)
	}
	if got, found, err := collection.AppendRaw(nil, []byte("next")); err != nil || !found || string(got) != `{"v":3}` {
		t.Fatalf("published next = %q/%v/%v, want v=3", got, found, err)
	}
	if _, found, err := collection.AppendRaw(nil, []byte("copy")); err != nil || found {
		t.Fatalf("shallow-copy mutation became visible: found=%v err=%v", found, err)
	}
}

func TestTableUpdateReleasesBatchAfterCallbackFailure(t *testing.T) {
	for _, test := range []struct {
		name string
		fail func(*WriteBatch) error
	}{
		{
			name: "error",
			fail: func(batch *WriteBatch) error {
				return errBatchOwnerCallback
			},
		},
		{
			name: "panic",
			fail: func(batch *WriteBatch) error {
				panic(errBatchOwnerCallback)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			collection, _ := openBatchTable(t, testBatchOptions(8))
			var retained *WriteBatch
			invoke := func() (err error, recovered any) {
				defer func() { recovered = recover() }()
				err = collection.Update(func(batch *WriteBatch) error {
					retained = batch
					if putErr := batch.Put([]byte("failed"), []byte(`{"v":1}`)); putErr != nil {
						return putErr
					}
					return test.fail(batch)
				})
				return err, nil
			}
			err, recovered := invoke()
			if test.name == "error" {
				if !errors.Is(err, errBatchOwnerCallback) || recovered != nil {
					t.Fatalf("callback result = %v, panic=%v", err, recovered)
				}
			} else if err != nil || recovered != errBatchOwnerCallback {
				t.Fatalf("callback result = %v, panic=%v", err, recovered)
			}
			requireClosedWriteBatch(t, retained)
			if collection.Len() != 0 {
				t.Fatalf("failed callback published %d rows", collection.Len())
			}
			if err := collection.Update(func(batch *WriteBatch) error {
				requireClosedWriteBatch(t, retained)
				return batch.Put([]byte("ok"), []byte(`{"v":2}`))
			}); err != nil {
				t.Fatalf("Update after %s: %v", test.name, err)
			}
			if got, found, err := collection.AppendRaw(nil, []byte("ok")); err != nil || !found || string(got) != `{"v":2}` {
				t.Fatalf("post-failure row = %q/%v/%v", got, found, err)
			}
		})
	}
}

func TestTableUpdateHandledAdmissionErrorIsNonSticky(t *testing.T) {
	collection, _ := openBatchTable(t, testBatchOptions(1))
	if err := collection.Update(func(batch *WriteBatch) error {
		if err := batch.Put([]byte("k"), []byte(`{"v":1}`)); err != nil {
			return err
		}
		if err := batch.Put([]byte("overflow"), []byte(`{"v":2}`)); !errors.Is(err, ErrBatchTooLarge) {
			return errors.New("second mutation did not fail with ErrBatchTooLarge")
		}
		if batch.Len() != 1 {
			return errors.New("rejected mutation changed batch length")
		}
		return batch.Put([]byte("k"), []byte(`{"v":3}`))
	}); err != nil {
		t.Fatalf("Update after handled admission error: %v", err)
	}
	if got, found, err := collection.AppendRaw(nil, []byte("k")); err != nil || !found || string(got) != `{"v":3}` {
		t.Fatalf("final row = %q/%v/%v", got, found, err)
	}
	if _, found, err := collection.AppendRaw(nil, []byte("overflow")); err != nil || found {
		t.Fatalf("rejected row = found %v err %v", found, err)
	}
}

func TestUpdateTablesBatchOwnerCannotBeReused(t *testing.T) {
	_, members, log := newCheckpointGroupTestResources(t, "user")
	user := members[0].Table
	var retained *DatabaseBatch
	var retainedCopy *DatabaseBatch
	var retainedWrite *WriteBatch
	var retainedWriteCopy *WriteBatch
	if err := UpdateTables(log, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		retained = batch
		copy := *batch
		retainedCopy = &copy
		byName, err := batch.Table("user")
		if err != nil {
			return err
		}
		byHandle, err := batch.TableHandle(user)
		if err != nil {
			return err
		}
		if byName != byHandle {
			return errors.New("DatabaseBatch lookup methods returned different handles")
		}
		retainedWrite = byName
		writeCopy := *byName
		retainedWriteCopy = &writeCopy
		if _, err := retainedCopy.Table("user"); !errors.Is(err, ErrTxnTable) {
			return errors.New("shallow DatabaseBatch copy remained active")
		}
		if _, err := retainedCopy.TableHandle(user); !errors.Is(err, ErrTxnTable) {
			return errors.New("shallow DatabaseBatch handle lookup remained active")
		}
		if err := retainedWriteCopy.Put([]byte("copy"), []byte(`{"v":0}`)); !errors.Is(err, ErrBatchClosed) {
			return errors.New("shallow WriteBatch copy remained active")
		}
		return byName.Put([]byte("k"), []byte(`{"v":1}`))
	}); err != nil {
		t.Fatal(err)
	}
	requireClosedDatabaseBatch(t, retained, user)
	requireClosedDatabaseBatch(t, retainedCopy, user)
	requireClosedWriteBatch(t, retainedWrite)
	requireClosedWriteBatch(t, retainedWriteCopy)

	if err := UpdateTables(log, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		if batch == retained || batch == retainedCopy {
			return errors.New("UpdateTables reused a public DatabaseBatch pointer")
		}
		requireClosedDatabaseBatch(t, retained, user)
		requireClosedDatabaseBatch(t, retainedCopy, user)
		requireClosedWriteBatch(t, retainedWrite)
		requireClosedWriteBatch(t, retainedWriteCopy)
		write, err := batch.TableHandle(user)
		if err != nil {
			return err
		}
		return write.Put([]byte("k"), []byte(`{"v":2}`))
	}); err != nil {
		t.Fatal(err)
	}
	if got, found, err := user.AppendRaw(nil, []byte("k")); err != nil || !found || string(got) != `{"v":2}` {
		t.Fatalf("UpdateTables row = %q/%v/%v", got, found, err)
	}
	if _, found, err := user.AppendRaw(nil, []byte("copy")); err != nil || found {
		t.Fatalf("shallow-copy mutation became visible: found=%v err=%v", found, err)
	}
}

func TestUpdateTablesBatchOwnerReleasedOnCallbackErrorOrPanic(t *testing.T) {
	for _, test := range []struct {
		name string
		fail func(*DatabaseBatch, *Table) error
	}{
		{
			name: "error",
			fail: func(*DatabaseBatch, *Table) error {
				return errBatchOwnerCallback
			},
		},
		{
			name: "panic",
			fail: func(*DatabaseBatch, *Table) error {
				panic(errBatchOwnerCallback)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, members, log := newCheckpointGroupTestResources(t, "user")
			user := members[0].Table
			var retained *DatabaseBatch
			var retainedWrite *WriteBatch
			invoke := func() (err error, recovered any) {
				defer func() { recovered = recover() }()
				err = UpdateTables(log, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
					retained = batch
					write, lookupErr := batch.Table("user")
					if lookupErr != nil {
						return lookupErr
					}
					retainedWrite = write
					if putErr := write.Put([]byte("failed"), []byte(`{"v":1}`)); putErr != nil {
						return putErr
					}
					return test.fail(batch, user)
				})
				return err, nil
			}
			err, recovered := invoke()
			if test.name == "error" {
				if !errors.Is(err, errBatchOwnerCallback) || recovered != nil {
					t.Fatalf("callback result = %v, panic=%v", err, recovered)
				}
			} else if err != nil || recovered != errBatchOwnerCallback {
				t.Fatalf("callback result = %v, panic=%v", err, recovered)
			}
			requireClosedDatabaseBatch(t, retained, user)
			requireClosedWriteBatch(t, retainedWrite)
			if user.Len() != 0 {
				t.Fatalf("failed UpdateTables published %d rows", user.Len())
			}
			if err := UpdateTables(log, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
				requireClosedDatabaseBatch(t, retained, user)
				requireClosedWriteBatch(t, retainedWrite)
				write, lookupErr := batch.TableHandle(user)
				if lookupErr != nil {
					return lookupErr
				}
				return write.Put([]byte("ok"), []byte(`{"v":2}`))
			}); err != nil {
				t.Fatalf("UpdateTables after %s: %v", test.name, err)
			}
		})
	}
}

func TestCheckpointGroupBatchOwnerCannotBeReused(t *testing.T) {
	members, group := newBatchOwnerCheckpointGroupTestStore(t, 1)
	user := members[1].Table
	var retained *DatabaseBatch
	var retainedCopy *DatabaseBatch
	var retainedWrite *WriteBatch
	var retainedWriteCopy *WriteBatch
	if err := group.Update(1, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		retained = batch
		copy := *batch
		retainedCopy = &copy
		byName, err := batch.Table("user")
		if err != nil {
			return err
		}
		byHandle, err := batch.TableHandle(user)
		if err != nil {
			return err
		}
		if byName != byHandle {
			t.Fatal("DatabaseBatch lookup methods returned different handles")
		}
		retainedWrite = byName
		writeCopy := *byName
		retainedWriteCopy = &writeCopy
		if _, err := retainedCopy.Table("user"); !errors.Is(err, ErrTxnTable) {
			t.Fatalf("shallow DatabaseBatch Table = %v, want ErrTxnTable", err)
		}
		if _, err := retainedCopy.TableHandle(user); !errors.Is(err, ErrTxnTable) {
			t.Fatalf("shallow DatabaseBatch TableHandle = %v, want ErrTxnTable", err)
		}
		if retainedWriteCopy.Len() != 0 {
			t.Fatalf("shallow WriteBatch Len() = %d, want 0", retainedWriteCopy.Len())
		}
		if err := retainedWriteCopy.Put([]byte("copy"), []byte(`{"n":1}`)); !errors.Is(err, ErrBatchClosed) {
			t.Fatalf("shallow WriteBatch Put = %v, want ErrBatchClosed", err)
		}
		if err := byName.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		if err := byName.Put([]byte("overflow"), []byte(`{"n":1}`)); !errors.Is(err, ErrBatchTooLarge) {
			return errors.New("second group mutation did not fail with ErrBatchTooLarge")
		}
		if byName.Len() != 1 {
			return errors.New("rejected group mutation changed batch length")
		}
		// The current owner remains usable after the handled admission error.
		if err := byName.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		system, err := batch.TableHandle(members[0].Table)
		if err != nil {
			return err
		}
		return system.Put([]byte("k"), []byte(`{"n":1}`))
	}); err != nil {
		t.Fatalf("Update with rejected shallow handles: %v", err)
	}
	requireClosedDatabaseBatch(t, retained, user)
	requireClosedDatabaseBatch(t, retainedCopy, user)
	requireClosedWriteBatch(t, retainedWrite)
	requireClosedWriteBatch(t, retainedWriteCopy)

	if err := group.Update(2, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		if batch == retained || batch == retainedCopy {
			t.Fatal("CheckpointGroup reused a public DatabaseBatch pointer")
		}
		requireClosedDatabaseBatch(t, retained, user)
		requireClosedDatabaseBatch(t, retainedCopy, user)
		requireClosedWriteBatch(t, retainedWrite)
		requireClosedWriteBatch(t, retainedWriteCopy)
		write, err := batch.TableHandle(user)
		if err != nil {
			return err
		}
		return write.Put([]byte("k"), []byte(`{"n":2}`))
	}); err != nil {
		t.Fatalf("Update after retained-handle checks: %v", err)
	}
	if got, found, err := members[1].Table.AppendRaw(nil, []byte("k")); err != nil || !found || string(got) != `{"n":2}` {
		t.Fatalf("group row = %q/%v/%v", got, found, err)
	}
}

func TestCheckpointGroupBatchOwnerReleasedOnCallbackErrorOrPanic(t *testing.T) {
	for _, test := range []struct {
		name string
		fail func(*DatabaseBatch, *Table) error
	}{
		{
			name: "error",
			fail: func(batch *DatabaseBatch, user *Table) error {
				return errBatchOwnerCallback
			},
		},
		{
			name: "panic",
			fail: func(batch *DatabaseBatch, user *Table) error {
				panic(errBatchOwnerCallback)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 8)
			user := members[1].Table
			var retained *DatabaseBatch
			var retainedWrite *WriteBatch
			invoke := func() (err error, recovered any) {
				defer func() { recovered = recover() }()
				err = group.Update(1, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
					retained = batch
					write, lookupErr := batch.Table("user")
					if lookupErr != nil {
						return lookupErr
					}
					retainedWrite = write
					if putErr := write.Put([]byte("failed"), []byte(`{"n":1}`)); putErr != nil {
						return putErr
					}
					return test.fail(batch, user)
				})
				return err, nil
			}
			err, recovered := invoke()
			if test.name == "error" {
				if !errors.Is(err, errBatchOwnerCallback) || recovered != nil {
					t.Fatalf("callback result = %v, panic=%v", err, recovered)
				}
			} else if err != nil || recovered != errBatchOwnerCallback {
				t.Fatalf("callback result = %v, panic=%v", err, recovered)
			}
			requireClosedDatabaseBatch(t, retained, user)
			requireClosedWriteBatch(t, retainedWrite)
			if members[1].Table.Len() != 0 {
				t.Fatalf("failed group callback published %d rows", members[1].Table.Len())
			}
			if err := group.Update(1, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
				requireClosedDatabaseBatch(t, retained, user)
				requireClosedWriteBatch(t, retainedWrite)
				write, lookupErr := batch.TableHandle(user)
				if lookupErr != nil {
					return lookupErr
				}
				return write.Put([]byte("ok"), []byte(`{"n":2}`))
			}); err != nil {
				t.Fatalf("Update after %s: %v", test.name, err)
			}
		})
	}
}

func TestWriteBatchOwnerWrapperHasOneWarmedAllocation(t *testing.T) {
	collection, _ := openBatchTable(t, testBatchOptions(8))
	callback := func(*WriteBatch) error { return nil }
	allocations := alloctest.PerRun(1_000, func() {
		if err := collection.Update(callback); err != nil {
			panic(err)
		}
	})
	if allocations != 1 {
		t.Fatalf("empty public Table.Update allocations = %.2f, want one owner wrapper", allocations)
	}
}

func TestPrivateUpdateReusesBatchOwnerWithoutAllocation(t *testing.T) {
	collection, _ := openBatchTable(t, testBatchOptions(8))
	var retained *WriteBatch
	var retainedCopy *WriteBatch
	if err := collection.Update(func(batch *WriteBatch) error {
		retained = batch
		copy := *batch
		retainedCopy = &copy
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	requireClosedWriteBatch(t, retained)
	if err := collection.updatePrimaryBatchPrivate(func(batch *WriteBatch) error {
		if batch == retained || batch == retainedCopy {
			return errors.New("private update borrowed a public wrapper")
		}
		requireClosedWriteBatch(t, retained)
		requireClosedWriteBatch(t, retainedCopy)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	noop := func(*WriteBatch) error { return nil }
	allocations := alloctest.PerRun(1_000, func() {
		if err := collection.updatePrimaryBatchPrivate(noop); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("warmed private empty Update allocations = %.2f, want 0", allocations)
	}
	if err := collection.Update(func(batch *WriteBatch) error {
		if batch == retained || batch == retainedCopy {
			return errors.New("public Update reused a stale wrapper")
		}
		requireClosedWriteBatch(t, retained)
		requireClosedWriteBatch(t, retainedCopy)
		return batch.Put([]byte("ok"), []byte(`{"v":2}`))
	}); err != nil {
		t.Fatal(err)
	}
}

var errBatchOwnerCallback = errors.New("batch owner callback failure")

func TestApplyWritesBorrowedRowsAndAtomicFailure(t *testing.T) {
	c, _ := openBatchTable(t, testBatchOptions(2))
	key := []byte("a")
	doc := []byte(`{"v":1}`)
	write := func(n int) error {
		i := 0
		return c.ApplyWrites(func() ([]byte, []byte, bool, bool) {
			key[0] = 'a' + byte(i)
			doc[5] = '1' + byte(i)
			i++
			return key, doc, false, i <= n
		})
	}
	if err := write(3); !errors.Is(err, ErrBatchTooLarge) || c.Len() != 0 {
		t.Fatalf("overflow returned %v with %d visible rows", err, c.Len())
	}
	if err := write(2); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"a": `{"v":1}`, "b": `{"v":2}`} {
		if got, found, err := c.AppendRaw(nil, []byte(k)); err != nil || !found || string(got) != want {
			t.Fatalf("%s = %s, found %t, err %v", k, got, found, err)
		}
	}
	i := 0
	if err := c.ApplyWrites(func() ([]byte, []byte, bool, bool) {
		i++
		if i == 1 {
			return []byte("a"), nil, true, true
		}
		return []byte("b"), []byte(`{"v":3}`), false, i == 2
	}); err != nil {
		t.Fatal(err)
	}
	if got, found, err := c.AppendRaw(nil, []byte("b")); c.Len() != 1 || err != nil || !found || string(got) != `{"v":3}` {
		t.Fatalf("mixed batch left %d rows, b = %s, found %t, err %v", c.Len(), got, found, err)
	}
}

func TestApplyWritesReusesPrivateHandle(t *testing.T) {
	c, _ := openBatchTable(t, testBatchOptions(2))
	var retained *WriteBatch
	if err := c.Update(func(b *WriteBatch) error { retained = b; return nil }); err != nil {
		t.Fatal(err)
	}
	next := func() ([]byte, []byte, bool, bool) {
		if retained.owned() {
			panic("public batch reactivated")
		}
		return nil, nil, false, false
	}
	if got := alloctest.PerRun(100, func() {
		if err := c.ApplyWrites(next); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("empty iterator allocated %v times", got)
	}
}
