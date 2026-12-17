package driver

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

// ReplicatedTriggerPrefix reserves the physical constraint namespace used
// by the schema rollout. Both the exact binding and a real CHECK travel in
// CREATE TABLE so an older reader cannot silently admit a forbidden row.
const ReplicatedTriggerPrefix = "__vibedb_trigger_v1_"

// ReplicatedTriggerCheck produces the physical SQL representation. Hex keeps
// the identifier case-insensitive even through unquoted SQL rewrites.
func ReplicatedTriggerCheck(tr TriggerInfo) (name, checkSQL string, err error) {
	if _, err = validateTriggerFields(tr); err != nil {
		return "", "", err
	}
	payload := tr.Name + "\x00" + tr.Function + "\x00" + tr.Predicate + "\x00" + tr.Message
	if tr.special() {
		payload += "\x00" + tr.options()
	}
	if len(payload) > ReplicatedChildSchemaMaxBytes/2 {
		return "", "", ErrReplicatedShardStoreProfile
	}
	checkSQL = "NOT (" + tr.Predicate + ")"
	if tr.special() {
		checkSQL = "1 = 1"
	}
	return ReplicatedTriggerPrefix + hex.EncodeToString([]byte(payload)), checkSQL, nil
}

// ParseReplicatedTriggerCheck distinguishes an ordinary CHECK from a
// physical row validator. Only DROP may omit the expression.
func ParseReplicatedTriggerCheck(name, checkSQL string) (TriggerInfo, bool, error) {
	var tr TriggerInfo
	encoded, ok := strings.CutPrefix(name, ReplicatedTriggerPrefix)
	if !ok {
		return tr, false, nil
	}
	if len(encoded) > ReplicatedChildSchemaMaxBytes {
		return tr, true, ErrReplicatedShardStoreProfile
	}
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return tr, true, ErrReplicatedShardStoreProfile
	}
	parts := strings.SplitN(string(raw), "\x00", 5)
	if len(parts) == 5 {
		if !tr.readOptions(parts[4]) {
			return tr, true, ErrReplicatedShardStoreProfile
		}
		parts = parts[:4]
	}
	if len(parts) != 4 {
		return tr, true, ErrReplicatedShardStoreProfile
	}
	tr.Name, tr.Function, tr.Predicate, tr.Message = parts[0], parts[1], parts[2], parts[3]
	canonical, sql, err := ReplicatedTriggerCheck(tr)
	if err != nil || canonical != name || checkSQL != "" && strings.TrimSpace(checkSQL) != sql {
		return TriggerInfo{}, true, ErrReplicatedShardStoreProfile
	}
	return tr, true, nil
}

// Only canonical bindings may be restored from durable or replicated
// metadata. In particular a second relation must be the opposite image
// of the same UPDATE, never an arbitrary catalog table.
func validTransitionQuery(fn *sqlfunc.Trigger, t TriggerInfo) bool {
	old := fn.Transition == "old"
	if !t.Transition || !t.Statement || !t.After || !fn.ReturnNull ||
		(!old && fn.Transition != "new") || !transitionEvent(t.Events, old) {
		return false
	}
	if right := fn.Query.Right; right != "" {
		if t.Events != uint8(ast.TriggerUpdate) || (old && right != "new") || (!old && right != "old") {
			return false
		}
	}
	return t.Body == fn.BindTransition(old)
}

func validateTriggerFields(tr TriggerInfo) ([]string, error) {
	if tr.Name == "" || tr.Function == "" {
		return nil, ErrReplicatedShardStoreProfile
	}
	for _, v := range [...]string{tr.Name, tr.Function, tr.Predicate, tr.Message, tr.Body} {
		if !utf8.ValidString(v) || strings.IndexByte(v, 0) >= 0 {
			return nil, ErrReplicatedShardStoreProfile
		}
	}
	if tr.Events == 3 || tr.Events > 7 {
		return nil, ErrReplicatedShardStoreProfile
	}
	if tr.Transition && (!tr.Statement || !tr.After) {
		return nil, ErrReplicatedShardStoreProfile
	}
	if tr.Body != "" {
		fn, err := sqlfunc.CompileTrigger(tr.Body)
		if err != nil || fn.Body == "" || tr.Predicate != fn.Predicate || tr.Message != fn.Message {
			return nil, ErrReplicatedShardStoreProfile
		}
		if fn.Query != nil {
			if !validTransitionQuery(fn, tr) {
				return nil, ErrReplicatedShardStoreProfile
			}
			return fn.Columns, nil
		}
		if fn.Join != nil {
			if _, _, err := compileTransitionPair(fn, tr); err != nil {
				return nil, ErrReplicatedShardStoreProfile
			}
			return fn.Columns, nil
		}
		if len(fn.Aggregates) != 0 {
			if !tr.Transition || !fn.ReturnNull || (fn.Transition != "old" && fn.Transition != "new") || !transitionEvent(tr.Events, fn.Transition == "old") || tr.Body != fn.BindTransition(fn.Transition == "old") {
				return nil, ErrReplicatedShardStoreProfile
			}
			return fn.Columns, nil
		}
		if fn.Transition != "" {
			return nil, ErrReplicatedShardStoreProfile
		}
		if tr.Transition {
			if fn.InsertTable == "" || len(fn.Steps) != 0 || !fn.ReturnNull || len(fn.Columns) == 0 || !transitionEvent(tr.Events, fn.UsesOld) {
				return nil, ErrReplicatedShardStoreProfile
			}
			for _, old := range fn.OldColumns {
				if !old {
					return nil, ErrReplicatedShardStoreProfile
				}
			}
			return fn.Columns, nil
		}
		if tr.Statement {
			if !validStatementProgram(fn) {
				return nil, ErrReplicatedShardStoreProfile
			}
			return nil, nil
		}
		deleting := tr.Events&uint8(ast.TriggerDelete) != 0
		if fn.InsertTable != "" && !tr.After || fn.RewriteColumn != "" && (tr.After || deleting) ||
			!tr.After && (fn.ReturnNull || fn.ReturnOld != deleting || deleting && tr.Events != uint8(ast.TriggerDelete)) {
			return nil, ErrReplicatedShardStoreProfile
		}
		return fn.Columns, nil
	}
	if tr.Statement {
		return nil, ErrReplicatedShardStoreProfile
	}
	cols, err := sqlfunc.ValidateTriggerPredicate(tr.Predicate)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrReplicatedShardStoreProfile, err)
	}
	return cols, nil
}

func validateReplicatedTriggers(m *tableMeta) error {
	if len(m.Triggers) == 0 {
		return nil
	}
	if m.Columnar || m.Schema == nil || len(m.Triggers) > maxTableTriggers {
		return ErrReplicatedShardStoreProfile
	}
	for i, tr := range m.Triggers {
		if i > 0 && tr.Name <= m.Triggers[i-1].Name {
			return ErrReplicatedShardStoreProfile
		}
		cols, err := validateTriggerFields(tr)
		if err != nil {
			return err
		}
		for _, col := range cols {
			matched := false
			for _, f := range m.Schema.Fields {
				if field, ok := unescapeTopLevelPointerKey(f.Path); ok && field == col && f.GeneratedExpr == "" {
					matched = true
					break
				}
			}
			if !matched {
				return fmt.Errorf("%w: invalid NEW field %q", ErrReplicatedShardStoreProfile, col)
			}
		}
	}
	return nil
}

func addReplicatedTrigger(m *tableMeta, tr TriggerInfo) error {
	i, exists := slices.BinarySearchFunc(m.Triggers, tr.Name, func(a TriggerInfo, b string) int { return strings.Compare(a.Name, b) })
	if exists || len(m.Triggers) >= maxTableTriggers {
		return ErrReplicatedShardStoreProfile
	}
	m.Triggers = slices.Insert(slices.Clone(m.Triggers), i, tr)
	return nil
}

// The CREATE TABLE path initially builds ordinary constraints. Promote
// reserved checks only on private shard candidates, never on a live table.
func bindReplicatedTriggers(m *tableMeta) error {
	for i := len(m.CheckNames) - 1; i >= 0; i-- {
		name := m.CheckNames[i]
		if !strings.HasPrefix(name, ReplicatedTriggerPrefix) {
			continue
		}
		if i >= len(m.Checks) || m.Checks[i] == "" {
			return ErrReplicatedShardStoreProfile
		}
		tr, _, err := ParseReplicatedTriggerCheck(name, m.Checks[i])
		if err != nil {
			return err
		}
		if err = addReplicatedTrigger(m, tr); err != nil {
			return err
		}
		m.Checks = slices.Delete(m.Checks, i, i+1)
		m.CheckNames = slices.Delete(m.CheckNames, i, i+1)
	}
	return validateReplicatedTriggers(m)
}

// ReplicatedDeclaredTriggers extracts the ordered immutable validator bindings
// from a retained physical declaration before shard storage exists.
func ReplicatedDeclaredTriggers(ct *ast.CreateTableStmt) ([]TriggerInfo, error) {
	if ct == nil {
		return nil, ErrReplicatedShardStoreProfile
	}
	m := tableMeta{}
	for i, name := range ct.CheckNames {
		if !strings.HasPrefix(name, ReplicatedTriggerPrefix) {
			continue
		}
		if i >= len(ct.CheckSQLs) || ct.CheckSQLs[i] == "" {
			return nil, ErrReplicatedShardStoreProfile
		}
		tr, _, err := ParseReplicatedTriggerCheck(name, ct.CheckSQLs[i])
		if err != nil {
			return nil, err
		}
		if err = addReplicatedTrigger(&m, tr); err != nil {
			return nil, err
		}
	}
	return m.Triggers, nil
}

// Preserve the exact v1 digest for declarations without triggers. A validator
// change must alter the replicated identity even if column layout is identical.
func replicatedTableDigest(m *tableMeta) [sha256.Size]byte {
	base := replicatedSchemaDigest(m.Schema)
	if len(m.Triggers) == 0 {
		return base
	}
	h := relationDigestPool.Get().(*relationDigestScratch)
	h.writeName("vibedb/sql/trigger-schema/v1")
	// Do not pass a stack array to hash.Hash.Write. That would move
	// base to the heap even on the no-trigger read path.
	copy(h.fields[:], base[:])
	_, _ = h.Write(h.fields[:sha256.Size])
	for _, tr := range m.Triggers {
		h.writeName(tr.Name)
		h.writeName(tr.Function)
		h.writeName(tr.Predicate)
		h.writeName(tr.Message)
		if tr.special() {
			// Same length-prefixed option bytes as tr.options(), without
			// allocating a concatenated copy of the trigger body.
			binary.LittleEndian.PutUint64(h.fields[:8], uint64(len(tr.Body))+1)
			h.fields[8] = tr.optionFlag()
			_, _ = h.Write(h.fields[:9])
			h.writeText(tr.Body)
		}
	}
	return h.finish()
}
