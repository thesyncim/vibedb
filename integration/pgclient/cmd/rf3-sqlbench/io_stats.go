package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const defaultCgroupIOStatPath = "/sys/fs/cgroup/io.stat"

type cgroupIOStat struct {
	RBytes int64 `json:"rbytes"`
	WBytes int64 `json:"wbytes"`
	RIOS   int64 `json:"rios"`
	WIOS   int64 `json:"wios"`
	DBytes int64 `json:"dbytes,omitempty"`
	DIOS   int64 `json:"dios,omitempty"`
}

type ioSample struct {
	Available     bool               `json:"available"`
	Source        string             `json:"source"`
	CapturedUTC   string             `json:"captured_utc"`
	Cgroup        cgroupIOStat       `json:"cgroup"`
	EngineMetrics map[string]float64 `json:"engine_metrics,omitempty"`
	Error         string             `json:"error,omitempty"`
}

type ioBracket struct {
	Available                bool               `json:"available"`
	Source                   string             `json:"source"`
	ElapsedNS                int64              `json:"elapsed_ns"`
	CommittedOps             int                `json:"committed_ops"`
	CommittedWrites          int                `json:"committed_writes"`
	LogicalRowBytesWritten   int64              `json:"logical_row_bytes_written"`
	LogicalDeltaBytesWritten int64              `json:"logical_delta_bytes_written,omitempty"`
	Before                   ioSample           `json:"before"`
	After                    ioSample           `json:"after"`
	Delta                    cgroupIOStat       `json:"delta"`
	EngineMetricsDelta       map[string]float64 `json:"engine_metrics_delta,omitempty"`
	ReadIOPS                 float64            `json:"read_iops"`
	WriteIOPS                float64            `json:"write_iops"`
	ReadMBPerSec             float64            `json:"read_mb_per_sec"`
	WriteMBPerSec            float64            `json:"write_mb_per_sec"`
	WriteIOsPerOp            float64            `json:"write_ios_per_op"`
	BytesWrittenPerOp        float64            `json:"bytes_written_per_op"`
	WriteAmplification       *float64           `json:"write_amplification,omitempty"`
}

func parseCgroupIOStat(content string) (cgroupIOStat, int, error) {
	var total cgroupIOStat
	devices := 0
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		devices++
		for _, field := range fields[1:] {
			k, v, ok := strings.Cut(field, "=")
			if !ok {
				continue
			}
			val, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return cgroupIOStat{}, 0, fmt.Errorf("parse io.stat %q: %w", field, err)
			}
			switch k {
			case "rbytes":
				total.RBytes += val
			case "wbytes":
				total.WBytes += val
			case "rios":
				total.RIOS += val
			case "wios":
				total.WIOS += val
			case "dbytes":
				total.DBytes += val
			case "dios":
				total.DIOS += val
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return cgroupIOStat{}, 0, err
	}
	return total, devices, nil
}

func readCgroupIOStat(path string) (cgroupIOStat, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return cgroupIOStat{}, false, err
	}
	stat, _, err := parseCgroupIOStat(string(raw))
	if err != nil {
		return cgroupIOStat{}, false, err
	}
	return stat, true, nil
}

func captureCRDBMetrics(ctx context.Context, conn *pgconn.PgConn) map[string]float64 {
	if conn == nil {
		return nil
	}
	qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// CockroachDB v26+ restricts crdb_internal.node_metrics unless
	// allow_unsafe_internals is enabled on the session. Ignore errors so older
	// versions without this setting continue to work.
	_, _ = conn.Exec(qCtx, "SET allow_unsafe_internals = true").ReadAll()
	const query = `SELECT name, sum(value) FROM crdb_internal.node_metrics
WHERE (
	name IN (
		'rocksdb.flushes',
		'rocksdb.compactions',
		'storage.wal.bytes_written',
		'storage.wal.fsync.latency-count',
		'storage.disk.write.bytes',
		'storage.disk.write.count'
	)
	OR name LIKE '%fsync%count%'
)
GROUP BY name`
	res := conn.ExecParams(qCtx, query, nil, nil, nil, nil).Read()
	if res.Err != nil || len(res.Rows) == 0 {
		return nil
	}
	metrics := make(map[string]float64, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) < 2 {
			continue
		}
		name := string(row[0])
		val, err := strconv.ParseFloat(string(row[1]), 64)
		if err != nil {
			continue
		}
		metrics[name] = val
	}
	if len(metrics) == 0 {
		return nil
	}
	return metrics
}

// captureIOSample reads cgroup I/O counters and, for CockroachDB, its engine
// metrics over admin. With a nil admin the metrics are read over a
// connection opened for this sample, so none is held idle across a trial.
func captureIOSample(ctx context.Context, c config, admin *pgconn.PgConn) ioSample {
	engine, cgroupPath := c.engine, c.ioStatPath
	if cgroupPath == "" {
		cgroupPath = defaultCgroupIOStatPath
	}
	sample := ioSample{
		CapturedUTC: time.Now().UTC().Format(time.RFC3339Nano),
		Source:      "unavailable",
	}
	stat, ok, err := readCgroupIOStat(cgroupPath)
	if ok {
		sample.Available = true
		sample.Source = "cgroup_v2_io_stat"
		sample.Cgroup = stat
	} else if err != nil {
		sample.Error = err.Error()
	}
	if engine == "cockroachdb" && admin != nil {
		sample.EngineMetrics = captureCRDBMetrics(ctx, admin)
	} else if engine == "cockroachdb" && c.adminEndpoint != "" {
		_ = withConnection(ctx, c.adminEndpoint, func(conn *pgconn.PgConn) error {
			sample.EngineMetrics = captureCRDBMetrics(ctx, conn)
			return nil
		})
	}
	return sample
}

func diffCgroupIOStat(before, after cgroupIOStat) cgroupIOStat {
	clamp := func(a, b int64) int64 {
		if b < a {
			return 0
		}
		return b - a
	}
	return cgroupIOStat{
		RBytes: clamp(before.RBytes, after.RBytes),
		WBytes: clamp(before.WBytes, after.WBytes),
		RIOS:   clamp(before.RIOS, after.RIOS),
		WIOS:   clamp(before.WIOS, after.WIOS),
		DBytes: clamp(before.DBytes, after.DBytes),
		DIOS:   clamp(before.DIOS, after.DIOS),
	}
}

func diffEngineMetrics(before, after map[string]float64) map[string]float64 {
	if len(before) == 0 || len(after) == 0 {
		return nil
	}
	delta := make(map[string]float64)
	for k, vAfter := range after {
		if vBefore, ok := before[k]; ok {
			d := vAfter - vBefore
			if d < 0 {
				d = 0
			}
			delta[k] = d
		}
	}
	if len(delta) == 0 {
		return nil
	}
	return delta
}

func logicalRowBytes(c config) int64 {
	// Primary schema: id TEXT (12 bytes "key-00000000"), bucket INT (8), score INT (8), payload TEXT (len(payload)=256)
	bytes := int64(len(key(0)) + 8 + 8 + len(payload))
	if multiDeltaEnabled(c) {
		bytes += 8 // counter INT
	}
	if packIndexesEnabled(c) {
		shared := c.sharedBytes
		if shared < 1 {
			shared = 256
		}
		bytes += int64(shared + len(packA(0)) + len(packB(0)))
	}
	return bytes
}

func committedWriteStats(c config, out result) (int, int64, int64) {
	var writes int
	switch out.Workload {
	case "update_existing", "update_multi_existing", "update_hot", "update_multi_hot", "update_uniform":
		writes = out.SuccessfulOps
	case "mixed_read_update", "mixed_uniform":
		for _, s := range out.Samples {
			if s.Error == "" && s.Operation == "update_existing" {
				writes++
			}
		}
	default:
		return 0, 0, 0
	}
	deltaBytesPerWrite := int64(8)
	if out.Workload == "update_multi_existing" || out.Workload == "update_multi_hot" {
		deltaBytesPerWrite = 16
	}
	return writes, int64(writes) * logicalRowBytes(c), int64(writes) * deltaBytesPerWrite
}

func buildIOBracket(before, after ioSample, elapsedNS int64, committedOps, committedWrites int, logicalRowBytesWritten, logicalDeltaBytesWritten int64, diag *diagnosticBracket) *ioBracket {
	b := &ioBracket{
		Available:                before.Available && after.Available,
		Source:                   before.Source,
		ElapsedNS:                elapsedNS,
		CommittedOps:             committedOps,
		CommittedWrites:          committedWrites,
		LogicalRowBytesWritten:   logicalRowBytesWritten,
		LogicalDeltaBytesWritten: logicalDeltaBytesWritten,
		Before:                   before,
		After:                    after,
	}
	if !b.Available {
		b.Source = "unavailable"
	} else {
		b.Delta = diffCgroupIOStat(before.Cgroup, after.Cgroup)
		elapsedSec := float64(elapsedNS) / 1e9
		if elapsedSec > 0 {
			b.ReadIOPS = float64(b.Delta.RIOS) / elapsedSec
			b.WriteIOPS = float64(b.Delta.WIOS) / elapsedSec
			b.ReadMBPerSec = float64(b.Delta.RBytes) / (1024 * 1024) / elapsedSec
			b.WriteMBPerSec = float64(b.Delta.WBytes) / (1024 * 1024) / elapsedSec
		}
		if committedOps > 0 {
			b.WriteIOsPerOp = float64(b.Delta.WIOS) / float64(committedOps)
			b.BytesWrittenPerOp = float64(b.Delta.WBytes) / float64(committedOps)
		}
		if logicalRowBytesWritten > 0 {
			wa := float64(b.Delta.WBytes) / float64(logicalRowBytesWritten)
			b.WriteAmplification = &wa
		}
	}
	b.EngineMetricsDelta = diffEngineMetrics(before.EngineMetrics, after.EngineMetrics)
	if diag != nil && len(diag.Deltas) > 0 {
		if b.EngineMetricsDelta == nil {
			b.EngineMetricsDelta = make(map[string]float64)
		}
		for _, nodeDelta := range diag.Deltas {
			for _, key := range []string{
				"ready_persist_attempts",
				"ready_persist_successes",
				"raft_ready_persisted",
				"raft_proposal_bytes",
				"observed_append_barriers",
			} {
				if v, ok := nodeDelta.Counters[key]; ok {
					b.EngineMetricsDelta["vibedb."+key] += float64(v)
				}
			}
		}
	}
	return b
}
