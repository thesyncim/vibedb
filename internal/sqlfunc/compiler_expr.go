package sqlfunc

import (
	"fmt"
	"math"
	"strings"
)

func (c *compiler) emitExpr(node exprNode) error {
	switch e := node.(type) {
	case *litExpr:
		switch e.kind {
		case KindNull:
			c.emit(opPushNull, 0, 0)
		case KindBool:
			v := uint32(0)
			if e.b {
				v = 1
			}
			c.emit(opPushBool, v, 0)
		case KindInt64:
			c.emit(opPushInt, c.addIntConst(e.i), 0)
		case KindFloat64:
			c.emit(opPushFloat, c.addFloatConst(e.f), 0)
		case KindText:
			c.emit(opPushText, c.addBytesConst(e.s), 0)
		}
		return nil

	case *paramExpr:
		if e.index < 1 || e.index > c.numParam {
			return &blockError{"42P02", fmt.Errorf("%w: parameter $%d out of range (function has %d parameters)", ErrCompile, e.index, c.numParam)}
		}
		c.emit(opLoadLocal, uint32(e.index-1), 0)
		return nil

	case *identExpr:
		if base, name, ok := strings.Cut(e.name, "."); ok {
			return c.emitRecordExpr(base, name)
		}
		b, ok := c.lookupLocal(e.name)
		if b.record != nil {
			return fmt.Errorf("%w: expected a record field", ErrCompile)
		}
		if !ok {
			return fmt.Errorf("%w: unknown identifier %q", ErrCompile, e.name)
		}
		c.emit(opLoadLocal, b.slot, 0)
		return nil

	case *unaryExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		if e.not {
			c.emit(opNot, 0, 0)
			return nil
		}
		if e.op == tokMinus {
			c.emit(opNeg, 0, 0)
		} else {
			c.emit(opPos, 0, 0)
		}
		return nil

	case *isExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		switch e.target {
		case "NULL":
			if e.not {
				c.emit(opIsNotNull, 0, 0)
			} else {
				c.emit(opIsNull, 0, 0)
			}
		case "TRUE":
			if e.not {
				c.emit(opIsNotTrue, 0, 0)
			} else {
				c.emit(opIsTrue, 0, 0)
			}
		case "FALSE":
			if e.not {
				c.emit(opIsNotFalse, 0, 0)
			} else {
				c.emit(opIsFalse, 0, 0)
			}
		}
		return nil

	case *castExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opCast, uint32(e.target), 0)
		return nil

	case *coalesceExpr:
		var doneJumps []int
		for i, arg := range e.args {
			if err := c.emitExpr(arg); err != nil {
				return err
			}
			if i < len(e.args)-1 {
				doneJumps = append(doneJumps, c.emit(opJumpIfNotNull, 0, 0))
				c.emit(opPop, 0, 0)
			}
		}
		endPC := len(c.fn.code)
		for _, j := range doneJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *caseExpr:
		var switchSlot uint32
		hasSwitch := e.switchExpr != nil
		if hasSwitch {
			switchSlot = c.allocLocal()
			if err := c.emitExpr(e.switchExpr); err != nil {
				return err
			}
			c.emit(opStoreLocal, switchSlot, 0)
		}
		var endJumps []int
		for _, w := range e.whens {
			if hasSwitch {
				c.emit(opLoadLocal, switchSlot, 0)
				if err := c.emitExpr(w.cond); err != nil {
					return err
				}
				c.emit(opEq, 0, 0)
			} else {
				if err := c.emitExpr(w.cond); err != nil {
					return err
				}
			}
			skip := c.emit(opJumpIfFalseOrNull, 0, 0)
			if err := c.emitExpr(w.then); err != nil {
				return err
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skip, len(c.fn.code))
		}
		if e.elseExpr != nil {
			if err := c.emitExpr(e.elseExpr); err != nil {
				return err
			}
		} else {
			c.emit(opPushNull, 0, 0)
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *betweenExpr:
		// Store val once so expr isn't evaluated twice.
		valSlot := c.allocLocal()
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opStoreLocal, valSlot, 0)

		c.emit(opLoadLocal, valSlot, 0)
		if err := c.emitExpr(e.low); err != nil {
			return err
		}
		c.emit(opGte, 0, 0)

		c.emit(opLoadLocal, valSlot, 0)
		if err := c.emitExpr(e.high); err != nil {
			return err
		}
		c.emit(opLte, 0, 0)

		c.emit(opAnd3VL, 0, 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil

	case *inExpr:
		valSlot := c.allocLocal()
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opStoreLocal, valSlot, 0)
		for i, item := range e.items {
			c.emit(opLoadLocal, valSlot, 0)
			if err := c.emitExpr(item); err != nil {
				return err
			}
			c.emit(opEq, 0, 0)
			if i > 0 {
				c.emit(opOr3VL, 0, 0)
			}
		}
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil

	case *binaryExpr:
		return c.emitBinaryExpr(e)

	case *callExpr:
		return c.emitCallExpr(e)

	default:
		return fmt.Errorf("%w: unsupported expression node %T", ErrCompile, node)
	}
}

func (c *compiler) emitBinaryExpr(e *binaryExpr) error {
	// Short-circuit 3VL AND / OR:
	// - FALSE AND rhs => FALSE (skip rhs)
	// - TRUE OR rhs => TRUE (skip rhs)
	if e.kwOp == "AND" {
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		shortFalse := c.emit(opJumpIfFalse, 0, 0)
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		c.emit(opAnd3VL, 0, 0)
		c.patchJump(shortFalse, len(c.fn.code))
		return nil
	}
	if e.kwOp == "OR" {
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		shortTrue := c.emit(opJumpIfTrue, 0, 0)
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		c.emit(opOr3VL, 0, 0)
		c.patchJump(shortTrue, len(c.fn.code))
		return nil
	}

	// Regex match operators: ~, ~*, !~, !~*
	if e.op == tokRegexMatch || e.op == tokRegexIMatch || e.op == tokRegexNotMatch || e.op == tokRegexNotIMat {
		foldCase := e.op == tokRegexIMatch || e.op == tokRegexNotIMat
		negate := e.op == tokRegexNotMatch || e.op == tokRegexNotIMat
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		if lit, ok := e.right.(*litExpr); ok && lit.kind == KindText {
			re, err := compilePGRegex(lit.s, "", foldCase)
			if err != nil {
				return err
			}
			negFlag := uint32(0)
			if negate {
				negFlag = 1
			}
			c.emit(opRegexpTestConst, c.addRegexConst(re), negFlag)
			return nil
		}
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		var flags uint32
		if foldCase {
			flags |= 1
		}
		if negate {
			flags |= 2
		}
		c.emit(opRegexpTestDyn, flags, 0)
		return nil
	}

	if err := c.emitExpr(e.left); err != nil {
		return err
	}
	if err := c.emitExpr(e.right); err != nil {
		return err
	}

	switch e.kwOp {
	case "LIKE":
		c.emit(opLike, uint32(e.esc), 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil
	case "ILIKE":
		c.emit(opILike, uint32(e.esc), 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil
	case "IS_DISTINCT":
		c.emit(opIsDistinct, 0, 0)
		return nil
	case "IS_NOT_DISTINCT":
		c.emit(opIsNotDistinct, 0, 0)
		return nil
	}

	switch e.op {
	case tokConcat:
		c.emit(opConcat, 0, 0)
	case tokPlus:
		c.emit(opAdd, 0, 0)
	case tokMinus:
		c.emit(opSub, 0, 0)
	case tokStar:
		c.emit(opMul, 0, 0)
	case tokSlash:
		c.emit(opDiv, 0, 0)
	case tokPercent:
		c.emit(opMod, 0, 0)
	case tokEq:
		c.emit(opEq, 0, 0)
	case tokNeq:
		c.emit(opNeq, 0, 0)
	case tokLt:
		c.emit(opLt, 0, 0)
	case tokLte:
		c.emit(opLte, 0, 0)
	case tokGt:
		c.emit(opGt, 0, 0)
	case tokGte:
		c.emit(opGte, 0, 0)
	default:
		return fmt.Errorf("%w: unsupported binary operator", ErrCompile)
	}
	return nil
}

func (c *compiler) emitCallExpr(e *callExpr) error {
	// Special compile-time pre-compilation for regexp_replace and regexp_match.
	if e.schema == "" || e.schema == "pg_catalog" || e.schema == "public" {
		if e.name == "regexp_replace" {
			return c.emitRegexpReplaceCall(e.args)
		}
		if e.name == "regexp_match" {
			return c.emitRegexpMatchCall(e.args)
		}
	}

	// Emit arguments left-to-right onto stack.
	if len(e.args) > math.MaxUint16 {
		return fmt.Errorf("%w: too many arguments in call to %s", ErrCompile, e.name)
	}
	for _, arg := range e.args {
		if err := c.emitExpr(arg); err != nil {
			return err
		}
	}

	if id, ok := lookupBuiltin(e.schema, e.name); ok {
		c.emit(opCallBuiltin, uint32(id), uint32(len(e.args)))
		return nil
	}

	refIdx := c.addUserCall(e.schema, e.name)
	c.emit(opCallUser, refIdx, uint32(len(e.args)))
	return nil
}

func (c *compiler) emitRegexpReplaceCall(args []exprNode) error {
	if len(args) < 3 || len(args) > 4 {
		return fmt.Errorf("%w: regexp_replace expects 3 or 4 arguments, got %d", ErrCompile, len(args))
	}
	patLit, patConst := args[1].(*litExpr)
	flagsConst := len(args) == 3
	flagsStr := ""
	if len(args) == 4 {
		if fl, ok := args[3].(*litExpr); ok && fl.kind == KindText {
			flagsConst = true
			flagsStr = fl.s
		}
	}
	if patConst && patLit.kind == KindText && flagsConst {
		re, err := compilePGRegex(patLit.s, flagsStr, false)
		if err != nil {
			return err
		}
		if err := c.emitExpr(args[0]); err != nil {
			return err
		}
		if err := c.emitExpr(args[2]); err != nil {
			return err
		}
		c.emit(opRegexpReplaceConst, c.addRegexConst(re), 0)
		return nil
	}

	for _, a := range args {
		if err := c.emitExpr(a); err != nil {
			return err
		}
	}
	c.emit(opRegexpReplaceDyn, uint32(len(args)), 0)
	return nil
}

func (c *compiler) emitRegexpMatchCall(args []exprNode) error {
	if len(args) < 2 || len(args) > 3 {
		return fmt.Errorf("%w: regexp_match expects 2 or 3 arguments, got %d", ErrCompile, len(args))
	}
	patLit, patConst := args[1].(*litExpr)
	flagsConst := len(args) == 2
	flagsStr := ""
	if len(args) == 3 {
		if fl, ok := args[2].(*litExpr); ok && fl.kind == KindText {
			flagsConst = true
			flagsStr = fl.s
		}
	}
	if patConst && patLit.kind == KindText && flagsConst {
		re, err := compilePGRegex(patLit.s, flagsStr, false)
		if err != nil {
			return err
		}
		if err := c.emitExpr(args[0]); err != nil {
			return err
		}
		c.emit(opRegexpMatchConst, c.addRegexConst(re), 0)
		return nil
	}

	for _, a := range args {
		if err := c.emitExpr(a); err != nil {
			return err
		}
	}
	c.emit(opRegexpMatchDyn, uint32(len(args)), 0)
	return nil
}
