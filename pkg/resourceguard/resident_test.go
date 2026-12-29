package resourceguard

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

const statusFixture = "Name:\tvibedb-shard\nUmask:\t0022\nState:\tS (sleeping)\n" +
	"VmPeak:\t 2489144 kB\nVmRSS:\t  412340 kB\nRssAnon:\t  398112 kB\n" +
	"RssFile:\t   14228 kB\nRssShmem:\t       0 kB\nThreads:\t42\n"

func TestParseProcStatusBytes(t *testing.T) {
	for _, test := range []struct {
		name   string
		status string
		key    string
		value  uint64
		ok     bool
	}{
		{"normal", statusFixture, "RssAnon", 398112 << 10, true},
		{"VmRSS", statusFixture, "VmRSS", 412340 << 10, true},
		{"prefix key is not a match", statusFixture, "Rss", 0, false},
		{"old kernel without RssAnon", "Name:\tx\nVmRSS:\t 100 kB\n", "RssAnon", 0, false},
		{"last line without newline", "VmRSS:\t1 kB\nRssAnon:\t7 kB", "RssAnon", 7 << 10, true},
		{"zero", "RssAnon:\t0 kB\n", "RssAnon", 0, true},
		{"largest representable", "RssAnon:\t18014398509481983 kB\n", "RssAnon", 18014398509481983 << 10, true},
		{"bytes overflow uint64", "RssAnon:\t18014398509481984 kB\n", "RssAnon", 0, false},
		{"huge digit run", "RssAnon:\t999999999999999999999999 kB\n", "RssAnon", 0, false},
		{"no digits", "RssAnon:\t kB\n", "RssAnon", 0, false},
		{"missing unit", "RssAnon:\t123\n", "RssAnon", 0, false},
		{"wrong unit", "RssAnon:\t123 MB\n", "RssAnon", 0, false},
		{"trailing garbage", "RssAnon:\t123 kBx\n", "RssAnon", 0, false},
		{"negative", "RssAnon:\t-5 kB\n", "RssAnon", 0, false},
		{"empty", "", "RssAnon", 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			value, ok := parseProcStatusBytes([]byte(test.status), test.key)
			if value != test.value || ok != test.ok {
				t.Fatalf("parse = (%d, %v), want (%d, %v)", value, ok, test.value, test.ok)
			}
		})
	}
	status := []byte(statusFixture)
	if allocs := testing.AllocsPerRun(1000, func() { _, _ = parseProcStatusBytes(status, "RssAnon") }); allocs != 0 {
		t.Fatalf("parser allocations = %v, want 0", allocs)
	}
}

var errStatusRead = errors.New("read failed")

type failingReaderAt struct{}

func (failingReaderAt) ReadAt([]byte, int64) (int, error) { return 0, errStatusRead }

func TestGuardMemorySourceSelection(t *testing.T) {
	for _, test := range []struct {
		name   string
		reader interface {
			ReadAt([]byte, int64) (int, error)
		}
		source MemorySource
		exact  uint64
	}{
		{"resident anon", bytes.NewReader([]byte(statusFixture)), MemorySourceResidentAnon, 398112 << 10},
		{"missing RssAnon falls back", bytes.NewReader([]byte("VmRSS:\t5 kB\n")), MemorySourceRuntimeMapped, 0},
		{"malformed falls back", bytes.NewReader([]byte("RssAnon:\tlots\n")), MemorySourceRuntimeMapped, 0},
		{"read error falls back", failingReaderAt{}, MemorySourceRuntimeMapped, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			g := New(Options{MaxMemoryBytes: 1 << 50, SampleInterval: time.Hour, statusReader: test.reader})
			snap := g.Snapshot()
			if snap.MemorySource != test.source {
				t.Fatalf("source = %v, want %v", snap.MemorySource, test.source)
			}
			if test.exact != 0 && snap.MemoryBytes != test.exact {
				t.Fatalf("memory = %d, want %d", snap.MemoryBytes, test.exact)
			}
			if snap.MemoryBytes == 0 {
				t.Fatal("fallback reported 0 memory")
			}
		})
	}
	if g := New(Options{SampleInterval: time.Hour}); g.Snapshot().MemorySource != MemorySourceNone {
		t.Fatalf("unconfigured memory source = %v", g.Snapshot().MemorySource)
	}
}

func TestGuardResidentRefreshAllocatesNothing(t *testing.T) {
	for _, test := range []struct {
		name   string
		reader interface {
			ReadAt([]byte, int64) (int, error)
		}
	}{
		{"resident", bytes.NewReader([]byte(statusFixture))},
		{"fallback", failingReaderAt{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			g := New(Options{MaxMemoryBytes: 1 << 50, SampleInterval: time.Hour, statusReader: test.reader})
			if allocs := testing.AllocsPerRun(1000, g.Refresh); allocs != 0 {
				t.Fatalf("Refresh allocations = %v, want 0", allocs)
			}
		})
	}
}
