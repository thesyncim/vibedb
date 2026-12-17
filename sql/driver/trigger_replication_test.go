package driver

import (
	"errors"
	"testing"
)

func TestReplicatedBindingRejectsTrigger(t *testing.T) {
	_, db, binding, _ := prepareReplicatedTestRoot(t, "trigger", false)
	defer db.Close()
	core := db.connector.db
	core.mu.Lock()
	meta := core.tables["docs"].meta
	meta.Triggers = []triggerMeta{{Name: "guard", Function: "guard_doc", Predicate: "id IS NULL", Message: "missing id"}}
	core.mu.Unlock()
	if _, err := db.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
		t.Fatalf("bind with trigger: %v", err)
	}
	core.mu.Lock()
	meta.Triggers = nil
	core.mu.Unlock()
	requireReplicatedShardStoreBind(t, db, binding, "docs")
}
