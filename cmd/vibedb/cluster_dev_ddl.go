//go:build !norepl

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/resourceguard"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Only the local dev supervisor owns provisioning paths and child processes.
// A private Unix socket exposes that cold capability to its gateway, without
// putting filesystem paths or process control in the SQL/query protocol.
func startDevDDL(ctx context.Context, cluster devClusterManifest, binary string, children []*devChild, path string, nodeArgs []string) (func(), error) {
	root := filepath.Dir(cluster.CatalogPath)
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, fmt.Errorf("%w: DDL socket path must be canonical absolute", errDevCluster)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%w: DDL socket path is not a socket", errDevCluster)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	server := &http.Server{ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 2 * time.Minute, MaxHeaderBytes: 4096,
		BaseContext: func(net.Listener) context.Context { return ctx },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/create-table" && r.URL.Path != "/drop-table" {
				http.NotFound(w, r)
				return
			}
			raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, sqldriver.ReplicatedChildSchemaMaxBytes))
			if err != nil {
				http.Error(w, "DDL exceeds its size bound", http.StatusBadRequest)
				return
			}
			tree, err := sqlast.ParseStatement(string(raw))
			if err != nil || r.URL.Path == "/create-table" && tree.CreateTable == nil ||
				r.URL.Path == "/drop-table" && tree.DropTable == nil {
				http.Error(w, "expected matching table DDL", http.StatusBadRequest)
				return
			}
			if tree.DropTable != nil {
				mu.Lock()
				defer mu.Unlock()
				removed, retireErr := retireDevTable(root, binary, &cluster, tree.DropTable.Table)
				if retireErr != nil {
					http.Error(w, retireErr.Error(), http.StatusInternalServerError)
					return
				}
				if removed {
					for _, child := range children {
						if signalErr := child.command.Process.Signal(syscall.SIGHUP); signalErr != nil {
							http.Error(w, signalErr.Error(), http.StatusServiceUnavailable)
							return
						}
					}
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}
			// CREATE TABLE writes a new group on every node: refuse it before
			// any preparation at the same disk hard reserve that makes the
			// nodes refuse INSERT. DROP TABLE above frees space and is never
			// refused.
			if err := admitDevCreateTable(cluster, nodeArgs); err != nil {
				http.Error(w, err.Error(), http.StatusInsufficientStorage)
				return
			}
			// Canonicalize the optional IF NOT EXISTS prefix. The gateway checks
			// existence against the replicated catalog, not this local inventory.
			ddl := "CREATE TABLE " + string(raw[tree.CreateTable.Pos:])
			name, _, err := parseDevTableDDL(ddl)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			fmt.Fprintf(os.Stdout, "development DDL preparing table=%q\n", name)
			if err := ctx.Err(); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			schemaPath := filepath.Join(root, "ddl-create-table.sql")
			if err := replaceDevFile(schemaPath, []byte(ddl)); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if err := ensureDevTables(root, binary, &cluster, schemaPath, nil); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			fmt.Fprintf(os.Stdout, "development DDL prepared table=%q; reloading %d nodes\n", name, len(children))
			// Signal follower nodes first so they register the group before the
			// primary PG frontend node (children[0]) loads and campaigns locally.
			if len(children) > 1 {
				for _, child := range children[1:] {
					if err := child.command.Process.Signal(syscall.SIGHUP); err != nil {
						http.Error(w, err.Error(), http.StatusServiceUnavailable)
						return
					}
				}
				timer := time.NewTimer(30 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					http.Error(w, ctx.Err().Error(), http.StatusServiceUnavailable)
					return
				case <-timer.C:
				}
			}
			if len(children) > 0 {
				if err := children[0].command.Process.Signal(syscall.SIGHUP); err != nil {
					http.Error(w, err.Error(), http.StatusServiceUnavailable)
					return
				}
			}
			fragmentPath, err := devTableCatalogPath(root, name)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			fragment, err := readDevFile(fragmentPath, 4<<20)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(fragment)
		}),
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	stop := func() {
		_ = server.Close()
		<-done
		// Join any in-flight provisioning before its child processes stop.
		mu.Lock()
		mu.Unlock()
		_ = os.Remove(path)
	}
	if err := os.Chmod(path, 0600); err != nil {
		stop()
		return nil, errors.Join(err, ctx.Err())
	}
	return stop, nil
}

// admitDevCreateTable checks every physical node's filesystem against the
// node disk guard thresholds carried in nodeArgs (the node defaults when a
// flag is absent), exactly as each serve-node child configures its own guard.
func admitDevCreateTable(cluster devClusterManifest, nodeArgs []string) error {
	softPct := resourceguard.DefaultNodeDiskSoftPressurePct
	hardPct := resourceguard.DefaultNodeDiskHardReservePct
	minFree := resourceguard.DefaultNodeDiskMinFreeBytes
	for i := 0; i+1 < len(nodeArgs); i += 2 {
		value := nodeArgs[i+1]
		var err error
		switch nodeArgs[i] {
		case "-disk-soft-pressure-pct":
			softPct, err = strconv.Atoi(value)
		case "-disk-hard-reserve-pct":
			hardPct, err = strconv.Atoi(value)
		case "-disk-min-free-bytes":
			minFree, err = strconv.ParseUint(value, 10, 64)
		}
		if err != nil {
			return err
		}
	}
	paths := make([]string, 0, len(cluster.NodeManifests))
	for _, node := range cluster.NodeManifests {
		paths = append(paths, filepath.Dir(node.ServeManifest))
	}
	opts, enabled := resourceguard.NodeDiskSpaceOptions(paths, softPct, hardPct, minFree, 0)
	if !enabled {
		return nil
	}
	opts.DisableHysteresis = true
	return resourceguard.NewDiskSpaceGuard(opts).AdmitUserWrite()
}
