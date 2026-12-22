package driver

import (
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The catalog owns only immutable metadata and the compiled runner pool.
// All transition queries for the same statement share one pair of scans.
type transitionQueryPlan struct {
	outputs int
}
type transitionQueryRows struct{ batch *transitionQueryBatch }
type transitionQueryBatch struct {
	old, fresh store.ScanBatch
	snapshots  [2]query.NamedSnapshot
	bytes      int64
}

func compileTransitionQuery(check *compiledCheckConstraint, a *triggerProgram) error {
	fn := a.fn
	q := fn.Query
	if q == nil || q.Outputs <= 0 || (fn.Transition != "old" && fn.Transition != "new") || (q.Right != "" && (q.Right == fn.Transition || (q.Right != "old" && q.Right != "new"))) {
		return errTriggerShape
	}
	var err error
	fn.InsertSQL, _, _, err = rewriteDriverNumberedParameters(fn.InsertSQL)
	if err != nil {
		return err
	}
	insert, err := ast.ParseStatement(fn.InsertSQL)
	if err != nil {
		return err
	}
	if insert.Insert == nil || insert.Insert.Table != fn.InsertTable || len(insert.Insert.Columns) != q.Outputs || len(insert.Insert.Rows) != 1 {
		return errTriggerShape
	}
	initCompiledStmtPool(&check.runner, q.SQL, nil)
	if check.runner.compileErr != nil {
		return check.runner.compileErr
	}
	stmt := check.runner.hot.Load().stmt
	if stmt.NumParams() != 0 || len(stmt.Columns()) != q.Outputs || (stmt.Table() != "old" && stmt.Table() != "new") {
		return errTriggerShape
	}
	a.insert = insert
	a.transition = &transitionQueryPlan{outputs: q.Outputs}
	return nil
}

func (r *transitionQueryRows) reset() {
	if r.batch == nil {
		return
	}
	if r.batch.bytes > 64<<10 {
		r.batch = nil
		return
	}
	r.batch.old.Reset()
	r.batch.fresh.Reset()
	r.batch.bytes = 0
}

var errTransitionQueryBudget = &wasmFuncError{"54000", "transition query exceeds intermediate memory limit"}

func (r *transitionQueryRows) observe(doc, old []byte) error {
	if r.batch == nil {
		r.batch = new(transitionQueryBatch)
	}
	b := r.batch
	if len(old) > 0 {
		if err := b.append(&b.old, old); err != nil {
			return err
		}
	}
	if len(doc) > 0 {
		return b.append(&b.fresh, doc)
	}
	return nil
}

func (b *transitionQueryBatch) append(dst *store.ScanBatch, doc []byte) error {
	if int64(len(doc)) > query.DefaultIntermediateBytes-b.bytes {
		return errTransitionQueryBudget
	}
	size, err := dst.Append(doc)
	if err != nil {
		return err
	}
	b.bytes += size
	if b.bytes > query.DefaultIntermediateBytes {
		return errTransitionQueryBudget
	}
	return nil
}

func (r *transitionQueryRows) emit(c *compiledCheckConstraint, emit triggerEmitter) error {
	a := c.action
	if a == nil || a.insert == nil || a.transition == nil || emit == nil {
		return errTriggerShape
	}
	if r.batch == nil {
		r.batch = new(transitionQueryBatch)
	}
	b := r.batch
	b.snapshots[0] = query.NamedSnapshot{Name: "old", Snapshot: b.old.Snapshot()}
	b.snapshots[1] = query.NamedSnapshot{Name: "new", Snapshot: b.fresh.Snapshot()}
	runner, err := c.runner.acquire()
	if err != nil {
		return err
	}
	// Do not cache a plan whose join workspace, result or borrowed inputs may
	// retain a large statement. Release also clears any failed materialization.
	keep := false
	defer func() {
		if keep {
			runner.exec.ClearBorrowedViews()
			c.runner.release(runner)
		} else {
			runner.exec.Release()
			runner.stmt.Release()
		}
	}()
	runner.exec.Options.MemoryBytes = query.DefaultIntermediateBytes
	runner.exec.Options.IntermediateBytes = query.DefaultIntermediateBytes
	runner.exec.Options.ResultBytes = query.DefaultIntermediateBytes
	cur, err := runner.stmt.RunInto(&runner.exec, query.FromNamedSnapshots(b.snapshots[:], runner.stmt.Table()), nil)
	if err != nil {
		return err
	}
	n := a.transition.outputs
	pairBound := int64(b.snapshots[0].Snapshot.Len()) * int64(b.snapshots[1].Snapshot.Len())
	keep = b.bytes <= 64<<10 && runner.exec.Result.RowCount <= 1024/n && (a.fn.Query.Right == "" || pairBound <= 4096)
	if runner.trigger == nil {
		runner.trigger = &triggerScratch{args: make([]any, n), slots: make([]triggerSlot, n)}
	}
	t := runner.trigger
	defer clear(t.args)
	defer clear(t.slots)
	for cur.Next() {
		t.images = t.images[:0]
		for i := range t.args {
			cell := cur.Cell(i)
			slot := &t.slots[i]
			switch cell.Kind() {
			case query.TypeNumber:
				if v, ok := cell.Int64(); ok {
					slot.integer = v
					t.args[i] = &slot.integer
				} else {
					start := len(t.images)
					t.images = cell.AppendJSON(t.images)
					slot.number = query.Number(byteview.String(t.images[start:]))
					t.args[i] = &slot.number
				}
			case query.TypeBool:
				t.args[i], _ = cell.Bool()
			case query.TypeString:
				slot.text, _ = cell.Text()
				t.args[i] = &slot.text
			case query.TypeNull:
				t.args[i] = nil
			default:
				return &wasmFuncError{"0A000", "transition query requires scalar output columns"}
			}
		}
		if err := emit(a.insert, a.fn.InsertSQL, t.args); err != nil {
			return err
		}
	}
	return nil
}
