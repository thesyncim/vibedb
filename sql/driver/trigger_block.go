package driver

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
)

// Each expression holds its own reusable execution pool. No execution
// state lives on the schema and jumps never cross a statement boundary.
type compiledTriggerBlock struct {
	rewrites    int
	code        []sqlfunc.TriggerStep
	expressions []*compiledCheckConstraint
}

func compileTriggerBlock(fn *sqlfunc.Trigger, table *tableMeta) (*compiledTriggerBlock, error) {
	b := &compiledTriggerBlock{code: fn.Steps, expressions: make([]*compiledCheckConstraint, len(fn.Steps))}
	for i, op := range b.code {
		if op.Predicate == nil && op.Action == nil {
			continue
		}
		c := new(compiledCheckConstraint)
		if op.Predicate != nil {
			initCompiledStmtPool(&c.runner, triggerQuery(op.Predicate.Predicate), table)
		} else {
			if op.Action.RewriteColumn != "" {
				b.rewrites++
			}
			compileRowTrigger(c, TriggerInfo{Body: op.Action.Body}, table)
		}
		if err := c.runner.compileErr; err != nil {
			return nil, err
		}
		b.expressions[i] = c
	}
	return b, nil
}

func triggerCondition(c *compiledCheckConstraint, doc, old []byte, paired bool) (bool, error) {
	r, err := c.runner.acquire()
	if err != nil {
		return false, err
	}
	defer c.runner.release(r)
	bindTriggerImages(r, doc, old, paired)
	cur, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	if err != nil {
		return false, err
	}
	return cur.Next(), nil
}

// Alternate between caller storage and a single scratch row for repeated
// assignments. The pooled image is never returned to the caller.
var triggerRowPool = sync.Pool{New: func() any { return new([]byte) }}

func releaseTriggerRow(row *[]byte) {
	if cap(*row) > 64<<10 {
		*row = nil
	}
	triggerRowPool.Put(row)
}

func (b *compiledTriggerBlock) run(dst, doc, old []byte, maxBytes int, emit triggerEmitter) ([]byte, error) {
	var scratch *[]byte
	if b.rewrites > 1 {
		scratch = triggerRowPool.Get().(*[]byte)
		defer releaseTriggerRow(scratch)
	}
	var rewritten, inScratch bool
	for pc := 0; pc < len(b.code); {
		op := &b.code[pc]
		switch {
		case op.Predicate != nil:
			pass, err := triggerCondition(b.expressions[pc], doc, old, op.Predicate.UsesOld)
			if err != nil {
				return nil, err
			}
			if !pass {
				pc = op.Jump
				continue
			}
		case op.Action != nil:
			var err error
			out := dst
			if rewritten && !inScratch {
				out = *scratch
			}
			doc, err = runRowTrigger(out, b.expressions[pc], TriggerInfo{}, doc, old, maxBytes, emit)
			if err != nil {
				return nil, err
			}
			if op.Action.RewriteColumn != "" {
				inScratch = rewritten && !inScratch
				rewritten = true
				if inScratch {
					*scratch = doc[:0]
				} else {
					dst = doc[:0]
				}
			}
		case op.Jump != 0:
			pc = op.Jump
			continue
		default:
			return nil, &wasmFuncError{"P0001", op.Message}
		}
		pc++
	}
	if inScratch {
		return append(dst[:0], doc...), nil
	}
	return doc, nil
}
