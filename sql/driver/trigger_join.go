package driver

import (
	"bytes"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func transitionPrimaryKey(col, pk string, keys []string) bool {
	if len(keys) > 1 || isSyntheticRowID(pk) {
		return false
	}
	name, ok := unescapeTopLevelPointerKey(pk)
	return ok && name == col && (len(keys) == 0 || keys[0] == pk)
}

type transitionPair struct {
	path string
	key  vibejson.CompiledPointer
}

func compileTransitionPair(fn *sqlfunc.Trigger, t TriggerInfo) (*transitionPair, *sqlfunc.Trigger, error) {
	if !t.Transition || !t.After || !t.Statement || t.Events != uint8(ast.TriggerUpdate) || !fn.ReturnNull || fn.Transition != "old" || fn.Join.Right != "new" || fn.BindTransition(true) != t.Body {
		return nil, nil, ErrReplicatedShardStoreProfile
	}
	path := "/" + strings.ReplaceAll(strings.ReplaceAll(fn.Join.Key, "~", "~0"), "/", "~1")
	ptr, err := vibejson.CompilePointer(path)
	if err != nil {
		return nil, nil, err
	}
	lowered, err := sqlfunc.CompileTrigger(fn.TransitionValues(true))
	return &transitionPair{path, ptr}, lowered, err
}

// A unique immutable key makes each row's two images its exact join pair.
// Reject a moving key, including a cascading update, before emitting the
// projection. Pairing by physical position alone would be incorrect.
func (p *transitionPair) check(m *tableMeta, old, doc []byte) error {
	if p.path != m.PrimaryKey || len(m.PrimaryKeys) > 1 {
		return ErrReplicatedShardStoreProfile
	}
	left, found, err := p.key.GetRaw(old)
	if err != nil || !found || left.IsNull() {
		return ErrUpdatePrimaryKey
	}
	right, found, err := p.key.GetRaw(doc)
	if err != nil || !found || right.IsNull() || !bytes.Equal(left.Bytes(), right.Bytes()) {
		return ErrUpdatePrimaryKey
	}
	return nil
}
