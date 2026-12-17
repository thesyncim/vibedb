package driver

import (
	"context"
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

// DynamicProcedure holds a single prepared command per CALL, never per
// catalog entry. It owns the text because VM strings borrow scratch space.
type DynamicProcedure[T interface{ Close() error }] struct {
	Step   T
	Args   []any
	source string
	index  int
	order  []int
}

func (d *DynamicProcedure[T]) Close() error {
	if d.source == "" {
		return nil
	}
	err := d.Step.Close()
	*d = DynamicProcedure[T]{}
	return err
}

// Finish releases borrowed inputs and drops unusually large plans. Gateways
// with table-level authorization always reprepare under the current identity.
func (d *DynamicProcedure[T]) Finish(err error, reuse bool) error {
	clear(d.Args)
	if !reuse || err != nil || len(d.source) > 64<<10 || len(d.order) > 1024 {
		if closeErr := d.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return err
}

// Bind verifies a single write before allowing the caller's ordinary
// prepare path to perform catalog lookup, authorization and routing.
func (d *DynamicProcedure[T]) Bind(ctx context.Context, p *Procedure, index int, locals []sqlfunc.Value, prepare func(context.Context, string, int) (T, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	slots := p.sql[index].order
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
			return &wasmFuncError{"0A000", "EXECUTE requires a single mutation"}
		}
		text := parts[0]
		if maxArg >= len(slots) {
			return &wasmFuncError{"42P02", "missing EXECUTE USING argument"}
		}
		tree, err := ast.ParseStatement(text)
		if err != nil {
			return err
		}
		if tree.Kind != ast.KindInsert && tree.Kind != ast.KindUpdate && tree.Kind != ast.KindDelete || tree.ReturnsRows() || tree.Params() != len(order) {
			return &wasmFuncError{"0A000", "EXECUTE requires a mutation with numbered parameters and no RETURNING"}
		}
		for i, n := range order {
			order[i] = slots[n]
		}
		step, err := prepare(ctx, text, len(order))
		if err != nil {
			return err
		}
		*d = DynamicProcedure[T]{source: source, index: index, Step: step, order: order, Args: make([]any, len(order))}
	}
	_, err := bindProcedureSlots(d.order, locals, d.Args)
	if err != nil {
		return d.Finish(err, false)
	}
	return nil
}

func (c *conn) prepareDynamic(ctx context.Context, text string, n int) (*stmt, error) {
	step, err := c.prepareContext(ctx, text)
	if err != nil {
		return nil, err
	}
	if err = step.preflightExec(n); err != nil {
		_ = step.Close()
		return nil, err
	}
	return step, nil
}
