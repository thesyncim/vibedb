package resourceguard

import (
	"math"
	"runtime/metrics"
)

// procStatusBufBytes bounds one /proc/self/status read. RssAnon sits in the
// first ~1.5 KiB on every kernel that reports it; a longer file (huge Groups
// line) is truncated harmlessly, and a missing key falls back.
const procStatusBufBytes = 4096

// MemorySource identifies how a Guard's memory sample was measured.
type MemorySource uint32

const (
	// MemorySourceNone: no memory watermark is configured, so nothing is sampled.
	MemorySourceNone MemorySource = iota
	// MemorySourceResidentAnon is Linux RssAnon from /proc/self/status:
	// resident private anonymous pages, which include the Go heap and the
	// touched pages of storemem/storeio arenas (MAP_PRIVATE|MAP_ANON, so no
	// RssShmem term). File-backed pages and fd-backed io_uring rings are not
	// included.
	MemorySourceResidentAnon
	// MemorySourceRuntimeMapped is the portable fallback: Go-runtime memory
	// not released to the OS plus OffHeapMappedBytes. It is an upper bound on
	// resident anonymous memory because mapped-but-untouched arena pages and
	// runtime pages not yet touched are counted.
	MemorySourceRuntimeMapped
	// MemorySourceInjected is a test sampler.
	MemorySourceInjected
)

// String returns the stable metrics label of the source.
func (source MemorySource) String() string {
	switch source {
	case MemorySourceResidentAnon:
		return "rss_anon"
	case MemorySourceRuntimeMapped:
		return "runtime_mapped"
	case MemorySourceInjected:
		return "injected"
	default:
		return "none"
	}
}

// sampleMemoryLocked runs under refreshMu on the bounded refresh path, never
// per request. The resident read is one pread into statusBuf and a scan of it:
// no allocation. Any read or parse failure falls back to the portable upper
// bound for this sample, so the guard never fails open to 0.
func (g *Guard) sampleMemoryLocked() (uint64, MemorySource) {
	if g.sampleMemory != nil {
		return g.sampleMemory(), MemorySourceInjected
	}
	if g.status != nil {
		n, _ := g.status.ReadAt(g.statusBuf[:], 0)
		if value, ok := parseProcStatusBytes(g.statusBuf[:n], "RssAnon"); ok {
			return value, MemorySourceResidentAnon
		}
	}
	return portableMemoryBytes(&g.runtimeSamples), MemorySourceRuntimeMapped
}

// portableMemoryBytes is Go-runtime memory not returned to the OS plus
// off-heap anonymous arenas. /memory/classes/total:bytes alone is the
// runtime's mapped address space, which never shrinks after a peak because it
// includes heap/released pages already scavenged back to the kernel; total
// minus released is what the Go memory limit governs. Arena bytes are counted
// as mapped, an upper bound on their residency.
// samples is caller-retained (Guard.runtimeSamples under refreshMu) because
// metrics.Read makes its argument escape: a local array would allocate on
// every refresh.
func portableMemoryBytes(samples *[2]metrics.Sample) uint64 {
	samples[0].Name = "/memory/classes/total:bytes"
	samples[1].Name = "/memory/classes/heap/released:bytes"
	metrics.Read(samples[:])
	var runtimeBytes uint64
	if samples[0].Value.Kind() == metrics.KindUint64 {
		runtimeBytes = samples[0].Value.Uint64()
		if samples[1].Value.Kind() == metrics.KindUint64 {
			runtimeBytes -= min(samples[1].Value.Uint64(), runtimeBytes)
		}
	}
	return runtimeBytes + OffHeapMappedBytes()
}

// parseProcStatusBytes returns the byte value of a "<key>:<blanks><digits> kB"
// line of /proc/<pid>/status. It allocates nothing. A missing key (RssAnon
// predates Linux 4.5), a missing or non-"kB" unit, no digits, or a value whose
// byte count overflows uint64 is reported as not ok.
func parseProcStatusBytes(status []byte, key string) (uint64, bool) {
	for start := 0; start < len(status); {
		end := start
		for end < len(status) && status[end] != '\n' {
			end++
		}
		line := status[start:end]
		start = end + 1
		if len(line) <= len(key) || line[len(key)] != ':' || string(line[:len(key)]) != key {
			continue
		}
		index := len(key) + 1
		for index < len(line) && (line[index] == ' ' || line[index] == '\t') {
			index++
		}
		digits := index
		var kib uint64
		for index < len(line) && line[index] >= '0' && line[index] <= '9' {
			digit := uint64(line[index] - '0')
			if kib > (math.MaxUint64/1024-digit)/10 {
				return 0, false
			}
			kib = kib*10 + digit
			index++
		}
		if index == digits {
			return 0, false
		}
		for index < len(line) && (line[index] == ' ' || line[index] == '\t') {
			index++
		}
		if string(line[index:]) != "kB" {
			return 0, false
		}
		return kib * 1024, true
	}
	return 0, false
}
