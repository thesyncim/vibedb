package spill

import (
	"errors"
	"io"
	"os"
	"testing"
)

func TestReuseAfterClose(t *testing.T) {
	if !Supported {
		t.Skip("requires spill")
	}
	dir := t.TempDir()
	var f File
	var l Log
	var a Array
	var x Index
	for i := range 5 {
		if err := f.Create(dir); err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if f.Size() != 0 || f.Err() != nil {
			t.Fatal("state from closed file")
		}
		if err := f.Create(dir); err == nil {
			t.Fatal("replaced live file")
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatal(entries, err)
		}
		l.Reset(&f)
		a.Reset(&f, 8)
		x.Reset(&f)
		if l.Bytes() != 0 || a.Len() != 0 || x.Len() != 0 {
			t.Fatal("stale metadata")
		}
		if i == 0 {
			writeHook = func(*fileHandle, []byte, int64) (int, error) { return 0, nil }
			_, err := l.Append([]byte("x"))
			if err == nil {
				err = l.Flush()
			}
			writeHook = nil
			if !errors.Is(err, io.ErrShortWrite) || f.Err() == nil {
				t.Fatal(err)
			}
		} else {
			data := []byte("12345678")
			ref, err := l.Append(data)
			if err != nil {
				t.Fatal(err)
			}
			saved := l.Get(ref)
			if _, err = a.Append(data); err != nil {
				t.Fatal(err)
			}
			rec := a.Get(0)
			for n := range 5000 {
				if err = x.Insert(uint64(n), uint64(n)); err != nil {
					t.Fatal(err)
				}
			}
			if string(saved) != "12345678" || string(rec) != "12345678" {
				t.Fatal("borrowed data changed")
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if len(f.regions) != 0 || f.file != nil {
			t.Fatal("retained mapping or file")
		}
	}
	if got := resetRegions(make([]arrayRegion, 65)); got != nil {
		t.Fatal("kept oversized descriptors")
	}
}

func BenchmarkFileReuse(b *testing.B) {
	if !Supported {
		b.Skip("requires spill")
	}
	dir := b.TempDir()
	var f File
	var l Log
	var a Array
	var x Index
	data := []byte("12345678")
	for _, name := range []string{"OpenClose", "Full"} {
		b.Run(name, func(b *testing.B) {
			once := func() {
				if err := f.Create(dir); err != nil {
					b.Fatal(err)
				}
				if name == "Full" {
					l.Reset(&f)
					a.Reset(&f, 8)
					x.Reset(&f)
					if _, err := l.Append(data); err != nil {
						b.Fatal(err)
					}
					if _, err := a.Append(data); err != nil {
						b.Fatal(err)
					}
					if err := x.Insert(1, 1); err != nil {
						b.Fatal(err)
					}
				}
				if err := f.Close(); err != nil {
					b.Fatal(err)
				}
			}
			once()
			b.ReportAllocs()
			for b.Loop() {
				once()
			}
		})
	}
}

func TestScratchRejectsEmbeddedNUL(t *testing.T) {
	if !Supported {
		t.Skip("requires spill")
	}
	var f File
	if err := f.Create(t.TempDir() + "\x00/ignored"); err == nil {
		f.Close()
		t.Fatal("silently shortened scratch directory")
	}
}
