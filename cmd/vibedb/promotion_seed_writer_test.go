//go:build !norepl

package main

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestVoterSeedCanonicalBytes(t *testing.T) {
	for _, extra := range []string{"node-2/é", strings.Repeat("x", 101), strings.Repeat("y/", 60) + "end"} {
		var got, want bytes.Buffer
		writer := voterSeedWriter{out: &got}
		standard := tar.NewWriter(&want)
		add := func(name string, size int, dir bool) {
			t.Helper()
			h := tar.Header{Name: name, Mode: 0600, Size: int64(size)}
			if dir {
				h.Mode = 0700
				h.Typeflag = tar.TypeDir
			}
			if err := standard.WriteHeader(&h); err != nil {
				t.Fatal(err)
			}
			if err := writer.member(name, int64(size), dir); err != nil {
				t.Fatal(err)
			}
			if !dir {
				data := bytes.Repeat([]byte{0x9a}, size)
				for _, chunk := range [][]byte{data[:size/2], data[size/2:]} {
					if _, err := standard.Write(chunk); err != nil {
						t.Fatal(err)
					}
					if _, err := writer.Write(chunk); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Fatalf("different tar bytes at %q, size %d", name, size)
			}
		}
		add("node-2/group-1", 0, true)
		for _, n := range []int{0, 1, 511, 512, 513, 65536, 65537} {
			add(strings.Repeat("x", 100), n, false)
		}
		if writer.extended != nil {
			t.Fatal("unexpected fallback")
		}
		add(extra, 17, false)
		add("node-2/last", 1, false)
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		if err := standard.Close(); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatal("trailer mismatch")
		}
	}
}

func TestVoterSeedLargeFileHeaders(t *testing.T) {
	for _, size := range []int64{1<<33 - 1, 1 << 33, 1 << 40} {
		var got, want bytes.Buffer
		writer := voterSeedWriter{out: &got}
		if err := writer.member("table", size, false); err != nil {
			t.Fatal(err)
		}
		if err := tar.NewWriter(&want).WriteHeader(&tar.Header{Name: "table", Mode: 0600, Size: size}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("size %d: different header", size)
		}
		if writer.Close() == nil {
			t.Fatal("accepted truncated transfer")
		}
	}
}

func TestVoterSeedWriterBounds(t *testing.T) {
	writer := voterSeedWriter{out: io.Discard}
	if err := writer.member("first", 1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("xx")); !errors.Is(err, tar.ErrWriteTooLong) {
		t.Fatal(err)
	}
	if err := writer.member("second", 0, false); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

func TestVoterSeedHeaderAllocations(t *testing.T) {
	w := voterSeedWriter{out: io.Discard}
	if n := testing.AllocsPerRun(100, func() {
		if err := w.member("node-2/member.vdb", 0, false); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("%v allocations per header", n)
	}
}

func TestVoterSeedSessionReset(t *testing.T) {
	var wire bytes.Buffer
	failed := borrowVoterSeed(&wire, bytes.NewReader(make([]byte, 8)))
	if err := failed.stream.member(strings.Repeat("x", 130), voterResumeThreshold, false); err != nil {
		t.Fatal(err)
	}
	if err := failed.finish(); err == nil {
		t.Fatal("short member accepted")
	}
	failed.release()
	wire.Reset()
	s := borrowVoterSeed(&wire, nil)
	defer s.release()
	if err := s.stream.member("ok", 0, false); err != nil {
		t.Fatal(err)
	}
	if err := s.finish(); err != nil {
		t.Fatal(err)
	}
	data := wire.Bytes()
	sum := sha256.Sum256(data[:len(data)-sha256.Size])
	if !bytes.Equal(data[len(data)-sha256.Size:], sum[:]) {
		t.Fatal("digest retained a previous stream")
	}
}
