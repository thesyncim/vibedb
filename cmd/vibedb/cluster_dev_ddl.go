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
	"strings"
	"sync"
	"syscall"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// Only the local dev supervisor owns provisioning paths and child processes.
// A private Unix socket exposes that cold capability to its gateway, without
// putting filesystem paths or process control in the SQL/query protocol.
func startDevDDL(ctx context.Context, cluster devClusterManifest, binary string, children []*devChild) (string, func(), error) {
	return startDevDDLAt(ctx, cluster, binary, children, "")
}

// startDevDDLAt is the same supervisor used by the legacy gateway, with an
// optional persisted socket path for an embedded physical-node frontend. The
// socket belongs to the node manifest's designated controller and is removed
// when the supervisor stops.
func startDevDDLAt(ctx context.Context, cluster devClusterManifest, binary string, children []*devChild, requestedPath string) (string, func(), error) {
	root := filepath.Dir(cluster.CatalogPath)
	directory := ""
	path := requestedPath
	if path == "" {
		var err error
		directory, err = os.MkdirTemp("", "vibedb-ddl-")
		if err != nil {
			return "", nil, err
		}
		path = filepath.Join(directory, "control.sock")
	} else {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return "", nil, fmt.Errorf("%w: DDL socket path must be canonical absolute", errDevCluster)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return "", nil, err
		}
		if info, err := os.Lstat(path); err == nil {
			if info.Mode()&os.ModeSocket == 0 {
				return "", nil, fmt.Errorf("%w: DDL socket path is not a socket", errDevCluster)
			}
			if err := os.Remove(path); err != nil {
				return "", nil, err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", nil, err
		}
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		if directory != "" {
			_ = os.Remove(directory)
		}
		return "", nil, err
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
			if err := provisionDevTable(root, binary, &cluster, name, ddl, ensureDevTables); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			fmt.Fprintf(os.Stdout, "development DDL prepared table=%q; loading three members\n", name)
			// Signal follower nodes first so they register the group before the
			// primary PG frontend node (children[0]) loads and campaigns locally.
			if len(children) > 1 {
				for _, child := range children[1:] {
					if err := child.command.Process.Signal(syscall.SIGHUP); err != nil {
						http.Error(w, err.Error(), http.StatusServiceUnavailable)
						return
					}
				}
				select {
				case <-ctx.Done():
					http.Error(w, ctx.Err().Error(), http.StatusServiceUnavailable)
					return
				case <-time.After(30 * time.Millisecond):
				}
				if err := children[0].command.Process.Signal(syscall.SIGHUP); err != nil {
					http.Error(w, err.Error(), http.StatusServiceUnavailable)
					return
				}
			} else if len(children) == 1 {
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
		if directory != "" {
			_ = os.Remove(directory)
		}
	}
	if err := os.Chmod(path, 0600); err != nil {
		stop()
		return "", nil, errors.Join(err, ctx.Err())
	}
	return path, stop, nil
}

// provisionDevTable plans and prepares one live CREATE TABLE. Every later
// CREATE re-prepares the whole inventory, and a physical plan reserves the
// next group ordinal on its nodes, so a plan this request added must not
// outlive its own failure: a declaration that fails preparation would
// otherwise fail every later CREATE. On failure the request restores the
// inventory and cluster manifest it started from, removes the group roots
// only its plan named (never served: the nodes load a group only after
// success), and regenerates the manifests, so it ends either prepared or
// rolled back. A crash during preparation leaves the plan for startup to
// resume, as before.
func provisionDevTable(root, binary string, cluster *devClusterManifest, name, ddl string,
	ensure func(string, string, *devClusterManifest, string, []string) error,
) error {
	inventoryPath := filepath.Join(root, "tables.vibejson")
	clusterPath := filepath.Join(root, "cluster.vibejson")
	inventoryBefore, inventoryErr := readDevFile(inventoryPath, 4<<20)
	if inventoryErr != nil && !errors.Is(inventoryErr, os.ErrNotExist) {
		return inventoryErr
	}
	clusterBefore, clusterErr := readDevFile(clusterPath, 4<<20)
	if clusterErr != nil && !errors.Is(clusterErr, os.ErrNotExist) {
		return clusterErr
	}
	plannedBefore, err := devTablePlan(inventoryBefore, name)
	if err != nil {
		return err
	}
	schemaPath := filepath.Join(root, "ddl-create-table.sql")
	if err := replaceDevFile(schemaPath, []byte(ddl)); err != nil {
		return err
	}
	manifestBefore := *cluster
	provisionErr := ensure(root, binary, cluster, schemaPath, nil)
	if provisionErr == nil || plannedBefore != nil {
		return provisionErr
	}
	rollback := func() error {
		inventoryAfter, err := readDevFile(inventoryPath, 4<<20)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		plan, err := devTablePlan(inventoryAfter, name)
		if err != nil {
			return err
		}
		if plan != nil {
			for _, groupRoot := range plan.GroupRoots {
				if groupRoot == "" {
					continue
				}
				if !strings.HasPrefix(filepath.Clean(groupRoot), filepath.Clean(root)+string(filepath.Separator)) {
					return fmt.Errorf("%w: plan group root %q is outside the cluster root", errDevCluster, groupRoot)
				}
				if err := os.RemoveAll(groupRoot); err != nil {
					return err
				}
			}
		}
		for _, file := range []struct {
			path string
			raw  []byte
			err  error
		}{{inventoryPath, inventoryBefore, inventoryErr}, {clusterPath, clusterBefore, clusterErr}} {
			if file.err != nil {
				if err := os.Remove(file.path); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
				continue
			}
			if err := replaceDevFile(file.path, file.raw); err != nil {
				return err
			}
		}
		*cluster = manifestBefore
		return ensure(root, binary, cluster, "", nil)
	}
	if rollbackErr := rollback(); rollbackErr != nil {
		return fmt.Errorf("%w; rolling back its plan also failed, so startup resumes it: %v", provisionErr, rollbackErr)
	}
	return fmt.Errorf("%w; the table was not created and its plan is rolled back", provisionErr)
}

// devTablePlan returns the inventory's plan for name, or nil.
func devTablePlan(raw []byte, name string) (*devTableProvision, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var inventory devTableInventory
	if err := vibejson.Unmarshal(raw, &inventory); err != nil {
		return nil, err
	}
	for i := range inventory.Tables {
		if inventory.Tables[i].Table == name {
			return &inventory.Tables[i], nil
		}
	}
	return nil, nil
}
