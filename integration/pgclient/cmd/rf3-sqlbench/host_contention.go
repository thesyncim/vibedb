package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

const defaultCgroupRoot = "/sys/fs/cgroup"

// hostContentionSample is one read of the benchmark's cgroup v2 CPU
// throttling counters and CPU and I/O pressure stall totals.
type hostContentionSample struct {
	err                    error
	cpuStat                bool
	nrThrottled, throttled uint64
	cpuPressure            bool
	cpuSome                uint64
	ioPressure             bool
	ioSome, ioFull         uint64
}

// hostContention records what the host took from a trial while it ran: CPU
// periods the cgroup was throttled by its quota and the time tasks stalled
// on CPU or I/O. A trial is contended when it was throttled at all; such a
// throughput describes the host, not the engine. Unavailable names why the
// counters could not be read (a host without cgroup v2, such as macOS).
type hostContention struct {
	Source              string  `json:"source"`
	Unavailable         string  `json:"unavailable,omitempty"`
	CPUThrottledPeriods uint64  `json:"cpu_throttled_periods"`
	CPUThrottledUsec    uint64  `json:"cpu_throttled_usec"`
	CPUPressureSomeUsec *uint64 `json:"cpu_pressure_some_usec,omitempty"`
	IOPressureSomeUsec  *uint64 `json:"io_pressure_some_usec,omitempty"`
	IOPressureFullUsec  *uint64 `json:"io_pressure_full_usec,omitempty"`
	Contended           bool    `json:"contended"`
}

func readHostContention(root string) hostContentionSample {
	if root == "" {
		root = defaultCgroupRoot
	}
	var sample hostContentionSample
	if raw, err := os.ReadFile(filepath.Join(root, "cpu.stat")); err != nil {
		sample.err = err
	} else if sample.nrThrottled, sample.throttled, err = parseCPUStatThrottling(string(raw)); err != nil {
		sample.err = err
	} else {
		sample.cpuStat = true
	}
	if raw, err := os.ReadFile(filepath.Join(root, "cpu.pressure")); err == nil {
		if some, _, ok := parsePressureTotals(string(raw)); ok {
			sample.cpuPressure, sample.cpuSome = true, some
		}
	}
	if raw, err := os.ReadFile(filepath.Join(root, "io.pressure")); err == nil {
		if some, full, ok := parsePressureTotals(string(raw)); ok {
			sample.ioPressure, sample.ioSome, sample.ioFull = true, some, full
		}
	}
	return sample
}

// parseCPUStatThrottling reads nr_throttled and throttled_usec from a cgroup
// v2 cpu.stat. A cgroup without a CPU quota still reports both as zero.
func parseCPUStatThrottling(content string) (uint64, uint64, error) {
	var periods, usec uint64
	var havePeriods, haveUsec bool
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("cpu.stat %s: %w", fields[0], err)
		}
		switch fields[0] {
		case "nr_throttled":
			periods, havePeriods = value, true
		case "throttled_usec":
			usec, haveUsec = value, true
		}
	}
	if !havePeriods || !haveUsec {
		return 0, 0, fmt.Errorf("cpu.stat has no throttling counters")
	}
	return periods, usec, nil
}

// parsePressureTotals reads the cumulative some and full stall totals, in
// microseconds, from a PSI file.
func parsePressureTotals(content string) (some, full uint64, ok bool) {
	var haveSome bool
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		for _, field := range fields[1:] {
			value, found := strings.CutPrefix(field, "total=")
			if !found {
				continue
			}
			total, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return 0, 0, false
			}
			switch fields[0] {
			case "some":
				some, haveSome = total, true
			case "full":
				full = total
			}
		}
	}
	return some, full, haveSome
}

func hostContentionDelta(before, after hostContentionSample) *hostContention {
	if !before.cpuStat || !after.cpuStat {
		reason := "cgroup v2 cpu.stat is not readable"
		if after.err != nil {
			reason = after.err.Error()
		} else if before.err != nil {
			reason = before.err.Error()
		}
		return &hostContention{Source: "unavailable", Unavailable: reason}
	}
	out := &hostContention{
		Source:              "cgroup_v2",
		CPUThrottledPeriods: counterDelta(before.nrThrottled, after.nrThrottled),
		CPUThrottledUsec:    counterDelta(before.throttled, after.throttled),
	}
	if before.cpuPressure && after.cpuPressure {
		some := counterDelta(before.cpuSome, after.cpuSome)
		out.CPUPressureSomeUsec = &some
	}
	if before.ioPressure && after.ioPressure {
		some, full := counterDelta(before.ioSome, after.ioSome), counterDelta(before.ioFull, after.ioFull)
		out.IOPressureSomeUsec, out.IOPressureFullUsec = &some, &full
	}
	out.Contended = out.CPUThrottledPeriods != 0 || out.CPUThrottledUsec != 0
	return out
}

func counterDelta(before, after uint64) uint64 {
	if after < before {
		return 0
	}
	return after - before
}

// summary is the per-trial log suffix.
func (h *hostContention) summary() string {
	switch {
	case h == nil:
		return ""
	case h.Source != "cgroup_v2":
		return "host_contention=unavailable"
	case h.Contended:
		return fmt.Sprintf("contended=true cpu_throttled_ms=%.1f", float64(h.CPUThrottledUsec)/1e3)
	default:
		return "contended=false"
	}
}

// withConnection runs use on a connection opened for it and closed after,
// so no connection is held idle between uses.
func withConnection(ctx context.Context, endpoint string, use func(*pgconn.PgConn) error) error {
	conn, err := pgconn.Connect(ctx, endpoint)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	return use(conn)
}
