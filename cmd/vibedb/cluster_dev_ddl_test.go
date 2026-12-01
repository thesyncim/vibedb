package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"
)

// A live CREATE TABLE whose preparation fails must not leave its plan behind:
// every later CREATE re-prepares the whole inventory and a physical plan
// reserves the next group root, so a declaration that failed preparation
// failed every later CREATE (on a live cluster, first by re-preparing it and,
// once only its inventory entry was removed, by the gap it left in the node
// group ordinals). The fake keeps exactly the contract of ensureDevTables
// that matters here: it persists the new plan, with the next group root,
// before preparing every planned table, and a group root that already exists
// cannot be prepared again.
func TestProvisionDevTableRollsBackItsOwnFailedPlan(t *testing.T) {
	root := t.TempDir()
	inventoryPath := filepath.Join(root, "tables.vibejson")
	read := func() devTableInventory {
		t.Helper()
		var inventory devTableInventory
		raw, err := readDevFile(inventoryPath, 4<<20)
		if errors.Is(err, os.ErrNotExist) {
			return inventory
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := vibejson.Unmarshal(raw, &inventory); err != nil {
			t.Fatal(err)
		}
		return inventory
	}
	names := func() []string {
		var out []string
		for _, table := range read().Tables {
			out = append(out, table.Table)
		}
		return out
	}
	errPrepare := errors.New("preparation refused the declaration")
	ensure := func(_ string, _ string, _ *devClusterManifest, schemaPath string, _ []string) error {
		inventory := read()
		if schemaPath != "" {
			raw, err := readDevFile(schemaPath, 1<<20)
			if err != nil {
				return err
			}
			name, _, err := parseDevTableDDL(string(raw))
			if err != nil {
				return err
			}
			if !slices.ContainsFunc(inventory.Tables, func(table devTableProvision) bool { return table.Table == name }) {
				plan := devTableProvision{Table: name, PlacementOrdinal: inventory.NextPlacement}
				plan.GroupRoots[0] = filepath.Join(root, "node-1", fmt.Sprintf("group-%d", inventory.NextPlacement))
				inventory.Tables = append(inventory.Tables, plan)
				inventory.NextPlacement++
				raw, err := vibejson.Marshal(&inventory)
				if err != nil {
					return err
				}
				if err := replaceDevFile(inventoryPath, raw); err != nil {
					return err
				}
			}
		}
		for _, table := range inventory.Tables {
			if _, err := os.Stat(filepath.Join(table.GroupRoots[0], "prepared")); err == nil {
				continue
			}
			if _, err := os.Stat(table.GroupRoots[0]); err == nil {
				return fmt.Errorf("group root %s already holds a partial preparation", table.GroupRoots[0])
			}
			if err := os.MkdirAll(table.GroupRoots[0], 0o700); err != nil {
				return err
			}
			if strings.HasPrefix(table.Table, "broken") {
				return errPrepare
			}
			if err := os.WriteFile(filepath.Join(table.GroupRoots[0], "prepared"), nil, 0o600); err != nil {
				return err
			}
		}
		return nil
	}
	var cluster devClusterManifest
	create := func(name string) error {
		return provisionDevTable(root, "shard", &cluster, name, "CREATE TABLE "+name+" (id TEXT PRIMARY KEY)", ensure)
	}

	if err := create("first"); err != nil {
		t.Fatal(err)
	}
	err := create("broken_one")
	if !errors.Is(err, errPrepare) || !strings.Contains(err.Error(), "rolled back") {
		t.Fatalf("failed CREATE err=%v", err)
	}
	if got := names(); !slices.Equal(got, []string{"first"}) || read().NextPlacement != 1 {
		t.Fatalf("failed CREATE left its plan: %q next=%d", got, read().NextPlacement)
	}
	if _, err := os.Stat(filepath.Join(root, "node-1", "group-1")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed CREATE left its group root: %v", err)
	}
	// The next CREATE reuses the released group ordinal and succeeds.
	if err := create("second"); err != nil {
		t.Fatalf("CREATE after a failed CREATE: %v", err)
	}
	if got := names(); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("inventory=%q", got)
	}

	// A plan the request did not add (a declaration startup will resume) is
	// not this request's to roll back.
	inventory := read()
	inventory.Tables = append(inventory.Tables, devTableProvision{Table: "broken_retained",
		GroupRoots: [3]string{filepath.Join(root, "node-1", "group-9")}})
	raw, err := vibejson.Marshal(&inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := replaceDevFile(inventoryPath, raw); err != nil {
		t.Fatal(err)
	}
	if err := create("broken_retained"); !errors.Is(err, errPrepare) || strings.Contains(err.Error(), "rolled back") {
		t.Fatalf("retained plan err=%v", err)
	}
	if got := names(); !slices.Contains(got, "broken_retained") {
		t.Fatalf("retained plan was removed: %q", got)
	}
}
