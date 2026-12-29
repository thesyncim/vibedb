package driver

import (
	"context"
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (a *triggerProgram) compileTriggerInserts() error {
	if a.fn.VM.HasDynamic {
		a.dynamicProc = Procedure{
			block: a.fn.VM.Program,
			sql:   make([]procedureStep, len(a.fn.VM.Inserts)),
		}
	}
	for i, op := range a.fn.VM.Inserts {
		if op.Text == "" {
			a.dynamicProc.sql[i] = procedureStep{
				order: op.Order,
				into:  a.fn.VM.Program.IntoTargets(i).Count > 0,
			}
			a.inserts = append(a.inserts, nil)
			continue
		}
		if a.fn.Steps[i].Action.InsertTable == "" {
			if a.fn.VM.HasDynamic {
				a.dynamicProc.sql[i] = procedureStep{sql: op.Text, order: op.Order}
			}
			a.inserts = append(a.inserts, nil)
			continue
		}
		stmt, err := ast.ParseStatement(op.Text)
		if err != nil {
			return err
		}
		ins := stmt.Insert
		if stmt.Kind != ast.KindInsert || ins == nil || ins.Table != a.fn.Steps[i].Action.InsertTable || ins.Source != nil || len(ins.Rows) != 1 || len(ins.Columns) == 0 || stmt.Params() != len(op.Order) || stmt.ReturnsRows() || ins.HasConflictAction() {
			return errors.New("expected static audit INSERT")
		}
		for _, v := range ins.Rows[0].Values {
			switch v.Kind {
			case ast.OperandString, ast.OperandNumber, ast.OperandParam, ast.OperandBool, ast.OperandNull:
			default:
				return errors.New("expected literal or variable in trigger VALUES")
			}
		}
		a.inserts = append(a.inserts, stmt)
	}
	return nil
}

type triggerVMFrame struct {
	duplicate *triggerDiagnostic
	scratch   sqlfunc.EvalScratch
	values    []sqlfunc.Value
	args      []any
	strings   []string
	owner     *triggerProgram
	emit      triggerEmitter
	tx        TriggerTransaction
	dynamic   *dynamicStep[*stmt]
}

func (f *triggerVMFrame) ExecMutation(ctx context.Context, i int, locals []sqlfunc.Value) error {
	op := f.owner.fn.VM.Inserts[i]
	if f.owner.inserts[i] == nil {
		plan, ok := f.tx.(*localTriggerPlan)
		if !ok || plan == nil || plan.owner == nil || plan.owner.conn == nil {
			return errors.New("trigger EXECUTE requires transaction")
		}
		call := procedureCall{conn: plan.owner.conn}
		if op.Text == "" {
			if f.dynamic == nil {
				f.dynamic = new(dynamicStep[*stmt])
			}
			d := f.dynamic
			if err := d.bind(ctx, &call, &f.owner.dynamicProc, i, locals, nil); err != nil {
				return err
			}
			target := f.owner.fn.VM.Program.IntoTargets(i)
			var err error
			if target.Count == 0 {
				err = call.ExecStep(ctx, d.step, d.args)
			} else {
				columns, rows, qerr := call.QueryStep(ctx, d.step, d.args, 0)
				if qerr != nil {
					err = qerr
				} else if rows != nil {
					err = fetchProcedureRow(target, locals, columns, rows)
				}
			}
			return d.finish(err, call.ReusePlans())
		}
		step, err := call.PrepareStep(ctx, op.Text, len(op.Order), false)
		if err != nil {
			return err
		}
		defer step.Close()
		args := f.args[:len(op.Order)]
		defer clear(args)
		defer clear(f.strings[:len(args)])
		if err := f.fillArgs(op.Order, locals, args); err != nil {
			return err
		}
		return call.ExecStep(ctx, step, args)
	}
	if f.emit == nil {
		return errors.New("audit insert requires transaction")
	}
	args := f.args[:len(op.Order)]
	defer clear(args)
	defer clear(f.strings[:len(args)])
	if err := f.fillArgs(op.Order, locals, args); err != nil {
		return err
	}
	return f.emit(f.owner.inserts[i], op.Text, args)
}

func (f *triggerVMFrame) fillArgs(order []int, locals []sqlfunc.Value, args []any) error {
	for j, n := range order {
		if n <= 0 || n > len(locals) {
			return errTriggerShape
		}
		v := &locals[n-1]
		switch v.Kind {
		case sqlfunc.KindNull:
			args[j] = nil
		case sqlfunc.KindInt64:
			args[j] = &v.Int64
		case sqlfunc.KindBool:
			args[j] = v.Bool
		case sqlfunc.KindFloat64:
			args[j] = &v.Float
		case sqlfunc.KindText:
			f.strings[j] = byteview.String(v.Bytes)
			args[j] = &f.strings[j]
		default:
			return errors.New("trigger variables must be scalar")
		}
	}
	return nil
}

func (a *triggerProgram) runVM(s *triggerScratch, cur query.Cursor, dst, doc []byte, maxBytes int, emit triggerEmitter, tx ...TriggerTransaction) ([]byte, error) {
	fn := a.fn
	if s.vm == nil {
		n := 0
		for _, op := range fn.VM.Inserts {
			n = max(n, len(op.Order))
		}
		s.vm = &triggerVMFrame{args: make([]any, n), strings: make([]string, n), values: make([]sqlfunc.Value, len(fn.Columns)), owner: a}
	}
	f := s.vm
	defer clear(f.values)
	defer f.scratch.ReleaseFrame()
	for i := range f.values {
		c := cur.Cell(i)
		switch c.Kind() {
		case query.TypeNull:
		case query.TypeNumber:
			if n, ok := c.Int64(); ok {
				f.values[i] = sqlfunc.Int64Value(n)
				continue
			}
			raw := byteview.String(c.JSON())
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				f.values[i] = sqlfunc.Int64Value(n)
			} else if f64, err := strconv.ParseFloat(raw, 64); err == nil {
				f.values[i] = sqlfunc.Float64Value(f64)
			} else {
				return nil, err
			}
		case query.TypeString:
			v, _ := c.TextBytes()
			f.values[i] = sqlfunc.TextValue(v)
		case query.TypeBool:
			v, _ := c.Bool()
			f.values[i] = sqlfunc.BoolValue(v)
		default:
			return nil, errors.New("trigger variables must be scalar")
		}
	}
	ctx := context.Background()
	if fn.RewriteColumn == "" || fn.VM.HasDynamic {
		f.emit = emit
		if len(tx) > 0 {
			f.tx = tx[0]
		}
		var conn *conn
		var outer *triggerVMFrame
		if plan, ok := f.tx.(*localTriggerPlan); ok && plan != nil {
			if fn.VM.HasDynamic && plan.ctx != nil {
				ctx = plan.ctx
			}
			conn = plan.owner.conn
			outer, conn.triggerFrame = conn.triggerFrame, f
		}
		if fn.RewriteColumn == "" {
			err := fn.VM.Program.EvalProcedure(ctx, f.values, &f.scratch, f)
			if f.dynamic != nil {
				_ = f.dynamic.Close()
			}
			if conn != nil {
				conn.triggerFrame = outer
			}
			if err != nil || f.duplicate != nil && cap(f.duplicate.message) > 4096 {
				f.duplicate = nil
			}
			f.emit = nil
			f.tx = nil
			return doc, err
		}
		v, err := fn.VM.Program.EvalProcedureInto(ctx, f.values, &f.scratch, f)
		if f.dynamic != nil {
			_ = f.dynamic.Close()
		}
		if conn != nil {
			conn.triggerFrame = outer
		}
		f.emit = nil
		f.tx = nil
		if err != nil {
			f.duplicate = nil
			return nil, err
		}
		return patchTriggerVMRewrite(s, dst, doc, fn.RewriteColumn, v, maxBytes)
	}
	v, err := fn.VM.Program.EvalInto(f.values, &f.scratch)
	if err != nil {
		return nil, err
	}
	return patchTriggerVMRewrite(s, dst, doc, fn.RewriteColumn, v, maxBytes)
}

func patchTriggerVMRewrite(s *triggerScratch, dst, doc []byte, col string, v sqlfunc.Value, maxBytes int) ([]byte, error) {
	var err error
	raw := s.encoded[:0]
	switch v.Kind {
	case sqlfunc.KindNull:
		raw = jsonNullBytes
	case sqlfunc.KindInt64:
		raw = strconv.AppendInt(raw, v.Int64, 10)
	case sqlfunc.KindFloat64:
		raw, err = appendScalarJSON(raw, v.Float)
	case sqlfunc.KindBool:
		raw = strconv.AppendBool(raw, v.Bool)
	case sqlfunc.KindText:
		raw = appendJSONStringBytes(raw, v.Bytes)
	default:
		return nil, errors.New("trigger variables must be scalar")
	}
	if err != nil {
		return nil, err
	}
	return patchJSONObjectInto(dst, doc, []jsonObjectPatch{{column: col, value: raw}}, maxBytes)
}
