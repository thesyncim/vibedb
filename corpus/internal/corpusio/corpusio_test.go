package corpusio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestIsAllZero(t *testing.T) {
	var buf [99]byte
	for n := 0; n <= 97; n++ {
		b := buf[1 : 1+n]
		if !IsAllZero(b) {
			t.Fatalf("rejected zero padding of length %d", n)
		}
		for i := range b {
			b[i] = 0x80
			if IsAllZero(b) {
				t.Fatalf("missed nonzero byte at %d of %d", i, n)
			}
			b[i] = 0
		}
	}
}

func TestCheckedMulAdd64(t *testing.T) {
	const max = math.MaxUint64
	for _, tc := range []struct {
		base, a, b, want uint64
		ok               bool
	}{
		{max, max, 0, max, true},
		{1, max / 2, 2, max, true},
		{2, max / 2, 2, 0, false},
		{0, 1 << 32, 1 << 32, 0, false},
	} {
		if got, ok := CheckedMulAdd64(tc.base, tc.a, tc.b); got != tc.want || ok != tc.ok {
			t.Fatalf("%+v: got (%d, %t)", tc, got, ok)
		}
	}
}

func TestDictionaryLookupZeroAlloc(t *testing.T) {
	prefix := strings.Repeat("x", 256)
	keys := []string{"a", "a\x00", "ab", prefix, prefix + "z", "é", "\xff"}
	for _, stride := range []uint32{12, 16, 24} {
		count := uint32(len(keys))
		dict := make([]byte, count*stride)
		var blob []byte
		for i, key := range keys {
			entry := dict[uint32(i)*stride:]
			binary.LittleEndian.PutUint32(entry, uint32(len(blob)))
			binary.LittleEndian.PutUint32(entry[4:], uint32(len(key)))
			blob = append(blob, key...)
		}
		for i, key := range keys {
			if idx, ok := LookupTerm(dict, blob, []byte(key), count, stride); !ok || idx != uint32(i) {
				t.Fatalf("stride %d: index for %q = (%d, %t)", stride, key, idx, ok)
			}
			for _, other := range keys {
				if CompareBytesString([]byte(key), other) != bytes.Compare([]byte(key), []byte(other)) {
					t.Fatalf("compare %q with %q", key, other)
				}
			}
		}
		for _, miss := range []string{"", "\x00", "b", prefix + "a", "\xff\x00"} {
			if _, ok := LookupTerm(dict, blob, []byte(miss), count, stride); ok {
				t.Fatalf("stride %d: unexpected match for %q", stride, miss)
			}
		}
		allocs := testing.AllocsPerRun(100, func() {
			i, ok := LookupTerm(dict, blob, []byte(prefix), count, stride)
			if !ok || CompareBytesString(termAt(dict, blob, i, stride), prefix) != 0 {
				t.Fatal("long prefix not found")
			}
		})
		if allocs != 0 {
			t.Fatalf("stride %d: %g allocations per lookup", stride, allocs)
		}
	}
}

func TestMapStoreIOErr(t *testing.T) {
	e := StoreErrors{
		TooLarge: errors.New("too large"), Closed: errors.New("closed"),
		Fault: errors.New("fault"), Corrupt: errors.New("corrupt"),
	}
	unrelated := errors.New("callback")
	if e.MapStoreIOErr(nil) != nil || e.MapStoreIOErr(unrelated) != unrelated {
		t.Fatal("changed nil or unrelated error")
	}
	for _, pair := range []struct{ cause, target error }{
		{storeio.ErrTooLarge, e.TooLarge},
		{storeio.ErrSealedClosed, e.Closed},
		{storeio.ErrMappedFault, e.Fault},
		{storeio.ErrSealedCorrupt, e.Corrupt},
	} {
		mapped := e.MapStoreIOErr(pair.cause)
		if !errors.Is(mapped, pair.cause) || !errors.Is(mapped, pair.target) || e.MapStoreIOErr(mapped) != mapped {
			t.Fatalf("incorrect mapping for %v: %v", pair.cause, mapped)
		}
		wrap := e
		wrap.WrapMapped = true
		if twice := wrap.MapStoreIOErr(mapped); twice == mapped || !errors.Is(twice, mapped) {
			t.Fatalf("lost callback error for %v", pair.cause)
		}
	}
}

func TestLinkImmutablePreservesExistingFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "image")
	if err := LinkImmutable(path, "stage-", "test", "image", []byte("original")); err != nil {
		t.Fatal(err)
	}
	if err := SyncDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := LinkImmutable(path, "stage-", "test", "image", []byte("replacement")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second link: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "original" {
		t.Fatalf("published image %q, err %v", data, err)
	}
	if n, err := RemoveOrphanTemps(dir, "stage-", "test"); err != nil || n != 0 {
		t.Fatalf("%d leftover staging files, err %v", n, err)
	}
}
