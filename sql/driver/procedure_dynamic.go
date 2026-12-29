package driver

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// dynamicStep holds a single prepared command per CALL, never per
// catalog entry. It owns the text because VM strings borrow scratch space.
type dynamicStep[S interface{ Close() error }] struct {
	step   S
	args   []any
	source string
	index  int
	order  []int
	ddl    bool
}

func (d *dynamicStep[S]) Close() error {
	if d.source == "" {
		return nil
	}
	err := d.step.Close()
	*d = dynamicStep[S]{}
	return err
}

// finish releases borrowed inputs and drops unusually large plans. Gateways
// with table-level authorization always reprepare under the current identity.
func (d *dynamicStep[S]) finish(err error, reuse bool) error {
	clear(d.args)
	if !reuse || d.ddl || err != nil || len(d.source) > 64<<10 || len(d.order) > 1024 {
		if closeErr := d.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return err
}

func isDynamicDDL(kind ast.Kind) bool {
	switch kind {
	case ast.KindCreateTable, ast.KindDropTable, ast.KindAlterTable,
		ast.KindCreateIndex, ast.KindDropIndex,
		ast.KindCreateView, ast.KindDropView,
		ast.KindCreateSequence, ast.KindAlterSequence, ast.KindDropSequence,
		ast.KindTruncate:
		return true
	}
	return false
}

// bind verifies a single statement before allowing the caller's ordinary
// prepare path to perform catalog lookup, authorization and routing.
func (d *dynamicStep[S]) bind(ctx context.Context, host ProcedureHost[S], p *Procedure, index int, locals []sqlfunc.Value, inputs []any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	slots := p.sql[index].order
	if len(slots) == 0 || slots[0] <= 0 || slots[0] > len(locals) {
		return &wasmFuncError{"42P02", "missing EXECUTE command argument"}
	}
	command := locals[slots[0]-1]
	switch command.Kind {
	case sqlfunc.KindNull:
		return &wasmFuncError{"22004", "query string argument of EXECUTE is null"}
	case sqlfunc.KindText:
	default:
		return &wasmFuncError{"42804", "EXECUTE command must be text"}
	}
	if d.source == "" || d.index != index || d.source != string(command.Bytes) {
		if err := d.Close(); err != nil {
			return err
		}
		source := string(command.Bytes)
		if strings.IndexByte(source, 0) >= 0 {
			return &wasmFuncError{"22021", "zero byte in EXECUTE command"}
		}
		rewritten, order, maxArg, err := rewriteNumberedSlots(source, false)
		if err != nil {
			return err
		}
		parts, err := ast.SplitStatements(rewritten)
		if err != nil {
			return err
		}
		if len(parts) != 1 {
			return &wasmFuncError{"0A000", "EXECUTE requires a single statement"}
		}
		text := parts[0]
		if maxArg >= len(slots) {
			return &wasmFuncError{"42P02", "missing EXECUTE USING argument"}
		}
		tree, err := ast.ParseStatement(text)
		if err != nil {
			return err
		}
		into := p.block.IntoTargets(index)
		write := tree.Kind == ast.KindInsert || tree.Kind == ast.KindUpdate || tree.Kind == ast.KindDelete
		_, singleNode := any(host).(*procedureCall)
		canDDL := singleNode
		if !canDDL {
			if cap, ok := any(host).(interface{ SupportsDynamicDDL() bool }); ok {
				canDDL = cap.SupportsDynamicDDL()
			}
		}
		ddl := canDDL && isDynamicDDL(tree.Kind) && into.Count == 0 && into.Cursor == 0
		if tree.Explain || write && into.Cursor != 0 || !write && !ddl && tree.Kind != ast.KindSelect || tree.ReturnsRows() != (into.Count > 0 || into.Cursor != 0) || tree.Params() != len(order) {
			return &wasmFuncError{"0A000", "EXECUTE requires a single mutation or a result-producing statement with INTO and numbered parameters"}
		}
		for i, n := range order {
			order[i] = slots[n]
		}
		step, err := host.PrepareStep(ctx, text, len(order), into.Count > 0 || into.Cursor != 0)
		if err != nil {
			return err
		}
		*d = dynamicStep[S]{source: source, index: index, step: step, order: order, args: make([]any, len(order)), ddl: ddl}
	}
	_, err := bindProcedureSlots(d.order, locals, inputs, d.args)
	if err != nil {
		return d.finish(err, false)
	}
	return nil
}

func (call *procedureCall) PrepareStep(ctx context.Context, text string, n int, into bool) (*stmt, error) {
	step, err := call.conn.prepareContext(ctx, text)
	if err != nil {
		return nil, err
	}
	if into {
		err = step.checkPositionalArgumentCount(n)
	} else {
		err = step.preflightExec(n)
	}
	if err != nil {
		_ = step.Close()
		return nil, err
	}
	return step, nil
}

// Adapt the connection-owned row buffer without allocating a cursor handle.
type procedureCursor rows

func (r *procedureCursor) Next() bool            { return r.cursor.Next() }
func (r *procedureCursor) Cell(i int) query.Cell { return r.cursor.Cell(i) }
func (r *procedureCursor) Close() error          { return (*rows)(r).Close() }

// ProcedureRows are the rows of one statement; the reader closes them.
type ProcedureRows interface {
	Next() bool
	Cell(int) query.Cell
	Close() error
}

// fetchProcedureRow copies only the first row before releasing the borrowed
// result. STRICT probes one more row without materializing a second set.
func fetchProcedureRow(target sqlfunc.IntoTargets, locals []sqlfunc.Value, columns []string, rows ProcedureRows) (err error) {
	defer func() {
		if e := rows.Close(); e != nil {
			err = errors.Join(e, err)
		}
	}()
	found := rows.Next()
	if !found && target.Strict {
		return &wasmFuncError{"P0002", "query returned no rows"}
	}
	if err = assignProcedureRow(target, locals, columns, rows, found); err != nil {
		return err
	}
	if found && (target.Strict || target.Single) && rows.Next() {
		return &wasmFuncError{"P0003", "query returned more than one row"}
	}
	return nil
}

func assignProcedureRow(target sqlfunc.IntoTargets, locals []sqlfunc.Value, columns []string, rows ProcedureRows, found bool) error {
	if target.IsRecord() {
		return target.StageRecord(locals, columns, found, func(i int) (sqlfunc.Value, error) { return procedureValue(rows.Cell(i)) })
	}
	values := locals[target.First : target.First+target.Count]
	if !found {
		clear(values)
		return nil
	}
	for i := range values {
		if i >= len(columns) {
			values[i] = sqlfunc.NullValue()
			continue
		}
		v, err := procedureValue(rows.Cell(i))
		if err != nil {
			return err
		}
		values[i] = v
	}
	return nil
}
func procedureValue(cell query.Cell) (sqlfunc.Value, error) {
	return cellToSQLFuncValue(cell, true, "EXECUTE INTO")
}

func cellToSQLFuncValue(cell query.Cell, clone bool, label string) (sqlfunc.Value, error) {
	switch cell.Kind() {
	case query.TypeNull:
		return sqlfunc.NullValue(), nil
	case query.TypeBool:
		v, _ := cell.Bool()
		return sqlfunc.BoolValue(v), nil
	case query.TypeString:
		v, _ := cell.TextBytes()
		if clone {
			v = bytes.Clone(v)
		}
		return sqlfunc.TextValue(v), nil
	case query.TypeNumber:
		if v, ok := cell.Int64(); ok {
			return sqlfunc.Int64Value(v), nil
		}
		raw := cell.Payload()
		if len(raw) == 0 {
			raw = cell.JSON()
		}
		if v, e := strconv.ParseInt(byteview.String(raw), 10, 64); e == nil {
			return sqlfunc.Int64Value(v), nil
		}
		if v, ok := cell.Float64(); ok {
			return sqlfunc.Float64Value(v), nil
		}
		return sqlfunc.NullValue(), &wasmFuncError{"22003", label + " numeric value out of range"}
	default:
		if label == "" {
			return sqlfunc.NullValue(), errors.New("trigger variables must be scalar")
		}
		return sqlfunc.NullValue(), &wasmFuncError{"42804", label + " requires scalar fields"}
	}
}
