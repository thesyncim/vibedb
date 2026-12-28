//go:build darwin

package durable

import (
	"bytes"
	"os"
	"os/exec"
	"testing"

	"golang.org/x/sys/unix"
)

func TestFileCloseAPFSReservation(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "reservation-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &fs); err != nil {
		t.Fatal(err)
	}
	if string(fs.Fstypename[:5]) != "apfs\x00" {
		t.Skip("requires APFS")
	}
	c, err := Create(f, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Put([]byte("row"), []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	read := func() []byte {
		t.Helper()
		data, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	blocks := func() uint64 {
		t.Helper()
		n, err := holePunchAllocatedBytes(f)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	original := read()
	reserve := unix.Fstore_t{Flags: unix.F_ALLOCATEALL, Posmode: unix.F_PEOFPOSMODE, Length: 4 << 20}
	if err := unix.FcntlFstore(f.Fd(), unix.F_PREALLOCATE, &reserve); err != nil {
		t.Fatal(err)
	}
	before := blocks()
	if before < uint64(len(original))+tailReclaimMinBytes {
		t.Fatalf("fixture has no excess reservation: allocation %d, length %d", before, len(original))
	}

	// Exercise exclusions against the same real surplus, without changing
	// the options or ownership of the live table.
	protected := &Table{tableResources: tableResources{file: f}}
	protected.options.PageSize = c.options.PageSize
	checkKept := func() {
		t.Helper()
		if err := protected.releaseExcessReservation(); err != nil || blocks() != before {
			t.Fatalf("protected reservation changed or failed: %v", err)
		}
	}
	protected.options.PhysicalCapacityBytes = 8 << 20
	checkKept()
	protected.options.PhysicalCapacityBytes = 0
	protected.options.MaterializationDamageGranule = 4096
	checkKept()
	protected.options.MaterializationDamageGranule = 0
	protected.exactRootRecoveryFloor.Store(1)
	checkKept()

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if after := blocks(); after >= before {
		t.Fatalf("close retained %d of %d allocated bytes", after, before)
	}
	if !bytes.Equal(read(), original) {
		t.Fatal("releasing excess blocks changed the file")
	}
}

func TestFileCloseInterruptedReservation(t *testing.T) {
	const env = "VIBEDB_TEST_RESERVATION_FILE"
	opts := testFileStoreOptions()
	if path := os.Getenv(env); path != "" {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		// Stop after the growth has reached disk, before restoring EOF.
		if err := f.Truncate(info.Size() + int64(opts.PageSize)); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	f, err := os.CreateTemp(t.TempDir(), "interrupted-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	key, value := []byte("row"), []byte(`{"n":1}`)
	if _, err := c.Put(key, value); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestFileCloseInterruptedReservation$")
	cmd.Env = append(os.Environ(), env+"="+f.Name())
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("extend: %v\n%s", err, output)
	}
	if after, err := f.Stat(); err != nil || after.Size() != info.Size()+int64(opts.PageSize) {
		t.Fatalf("missing unreferenced page: %v %v", after, err)
	}
	if report, err := Verify(f); err != nil || !report.OK() {
		t.Fatalf("after interruption: %+v %v", report, err)
	}
	c, err = Open(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got, ok, err := c.AppendRaw(nil, key); err != nil || !ok || !bytes.Equal(got, value) {
		t.Fatalf("recovered row = %q, found %t, err %v", got, ok, err)
	}
	if _, err := c.Put(key, []byte(`{"n":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if report, err := Verify(f); err != nil || !report.OK() {
		t.Fatalf("after next write: %+v %v", report, err)
	}
}

// Measure only the extra work at close. The file stays open and creating
// the surplus allocation is outside the measured interval.
func BenchmarkFileCloseReservation(b *testing.B) {
	for _, name := range []string{"ordinary", "surplus"} {
		b.Run(name, func(b *testing.B) {
			f, err := os.CreateTemp(b.TempDir(), "reservation-*")
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			var fs unix.Statfs_t
			if err := unix.Fstatfs(int(f.Fd()), &fs); err != nil {
				b.Fatal(err)
			}
			if string(fs.Fstypename[:5]) != "apfs\x00" {
				b.Skip("requires APFS")
			}
			c := &Table{tableResources: tableResources{file: f}}
			c.options.PageSize = 4096
			if err := f.Truncate(4096); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if name == "surplus" {
					b.StopTimer()
					reserve := unix.Fstore_t{Flags: unix.F_ALLOCATEALL, Posmode: unix.F_PEOFPOSMODE, Length: 1 << 20}
					if err := unix.FcntlFstore(f.Fd(), unix.F_PREALLOCATE, &reserve); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
				if err := c.releaseExcessReservation(); err != nil {
					b.Fatal(err)
				}
			}
			if n, err := holePunchAllocatedBytes(f); err != nil || n > 4096 {
				b.Fatalf("unexpected allocation %d, err %v", n, err)
			}
		})
	}
}
