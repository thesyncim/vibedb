package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type pgTableSize struct {
	Table      string `json:"table"`
	TableBytes int64  `json:"table_bytes"`
	IndexBytes int64  `json:"index_bytes"`
	TotalBytes int64  `json:"total_bytes"`
}

type pgEnvironment struct {
	Version       string            `json:"version"`
	Settings      map[string]string `json:"settings"`
	DatabaseBytes int64             `json:"database_bytes"`
	Tables        []pgTableSize     `json:"tables"`
	Container     string            `json:"container,omitempty"`
	DockerStats   string            `json:"docker_stats,omitempty"`
	DockerError   string            `json:"docker_error,omitempty"`
}

type vibedbEnvironment struct {
	Path           string `json:"path,omitempty"`
	DSN            bool   `json:"external_pgwire,omitempty"`
	Mode           string `json:"mode"`
	ApparentBytes  int64  `json:"apparent_bytes"`
	AllocatedBytes int64  `json:"allocated_bytes"`
	Files          int    `json:"files"`
	DiskError      string `json:"disk_error,omitempty"`
}

type processMemory struct {
	RSSBytes      int64  `json:"rss_bytes"`
	RSSError      string `json:"rss_error,omitempty"`
	GoHeapInuse   uint64 `json:"go_heap_inuse_bytes"`
	GoSys         uint64 `json:"go_sys_bytes"`
	NumGoroutines int    `json:"goroutines"`
}

var pgSettingNames = []string{
	"shared_buffers", "work_mem", "effective_cache_size", "maintenance_work_mem",
	"max_parallel_workers_per_gather", "random_page_cost", "jit", "max_connections",
	"hnsw.ef_search",
}

func collectPG(ctx context.Context, conn *pgx.Conn, tables []string, container string) pgEnvironment {
	env := pgEnvironment{Settings: map[string]string{}, Container: container}
	_ = conn.QueryRow(ctx, "SELECT version()").Scan(&env.Version)
	for _, name := range pgSettingNames {
		var v string
		if err := conn.QueryRow(ctx, "SELECT current_setting($1, true)", name).Scan(&v); err == nil {
			env.Settings[name] = v
		}
	}
	_ = conn.QueryRow(ctx, "SELECT pg_database_size(current_database())").Scan(&env.DatabaseBytes)
	for _, t := range tables {
		ts := pgTableSize{Table: t}
		err := conn.QueryRow(ctx, "SELECT pg_table_size($1::regclass), pg_indexes_size($1::regclass), pg_total_relation_size($1::regclass)", t).
			Scan(&ts.TableBytes, &ts.IndexBytes, &ts.TotalBytes)
		if err == nil {
			env.Tables = append(env.Tables, ts)
		}
	}
	if container != "" {
		env.DockerStats, env.DockerError = dockerStats(container)
	}
	return env
}

// dockerStats reports the container's memory and CPU through the docker CLI.
// On macOS the container runs inside Docker Desktop's Linux VM.
func dockerStats(container string) (string, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format",
		"mem={{.MemUsage}} mem%={{.MemPerc}} cpu%={{.CPUPerc}}", container).CombinedOutput()
	if err != nil {
		return "", strings.TrimSpace(err.Error() + ": " + string(out))
	}
	return strings.TrimSpace(string(out)), ""
}

// collectVibeDBDisk measures a VibeDB database on disk. A database at
// path.vdb is the catalog file plus sibling files and directories named
// path.vdb.* (tables, sequences, sidecars), so those are walked too; a
// directory path is walked whole. ApparentBytes sums file sizes;
// AllocatedBytes sums allocated blocks, the figure du reports.
func collectVibeDBDisk(path string) (apparent, allocated int64, files int, err error) {
	roots := []string{path}
	if info, serr := os.Stat(path); serr == nil && !info.IsDir() {
		entries, derr := os.ReadDir(filepath.Dir(path))
		if derr != nil {
			return 0, 0, 0, derr
		}
		prefix := filepath.Base(path) + "."
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), prefix) {
				roots = append(roots, filepath.Join(filepath.Dir(path), e.Name()))
			}
		}
	}
	for _, root := range roots {
		err = filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if d.IsDir() {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			files++
			apparent += info.Size()
			allocated += allocatedBytes(info)
			return nil
		})
		if err != nil {
			return
		}
	}
	return
}

// selfMemory reports this process's resident set size via ps(1), which is
// the current RSS on both Linux and macOS, plus Go runtime figures.
func selfMemory() processMemory {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	pm := processMemory{GoHeapInuse: m.HeapInuse, GoSys: m.Sys, NumGoroutines: runtime.NumGoroutine()}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		pm.RSSError = err.Error()
		return pm
	}
	kb, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		pm.RSSError = fmt.Sprintf("parse ps output %q: %v", out, err)
		return pm
	}
	pm.RSSBytes = kb * 1024
	return pm
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
