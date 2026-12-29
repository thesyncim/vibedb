package sql

import "strconv"

func (p *Parser) parseCreateSequence() error {
	p.createSeq = CreateSequenceStmt{}
	p.advance() // SEQUENCE
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.createSeq.IfNotExists = exists
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.createSeq.Name, p.createSeq.Pos = name, pos
	opts, err := p.parseSequenceOptions(false, false)
	if err != nil {
		return err
	}
	p.createSeq.Options = opts
	return p.expectEnd()
}

func (p *Parser) parseAlterSequence() error {
	p.alterSeq = AlterSequenceStmt{}
	p.advance() // SEQUENCE
	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	p.alterSeq.IfExists = exists
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.alterSeq.Name, p.alterSeq.Pos = name, pos
	if tokenTextEqual(p.tok, "OWNER") {
		p.advance() // OWNER
		if err := p.expectKeyword(kwTo, "TO after OWNER"); err != nil {
			return err
		}
		owner, err := p.parseOwnerRoleTarget()
		if err != nil {
			return err
		}
		p.alterSeq.HasOwnerTo = true
		p.alterSeq.OwnerTo = owner
		return p.expectEnd()
	}
	opts, err := p.parseSequenceOptions(true, false)
	if err != nil {
		return err
	}
	p.alterSeq.Options = opts
	return p.expectEnd()
}

func (p *Parser) parseDropSequence() error {
	p.dropSeq = DropSequenceStmt{}
	p.advance() // SEQUENCE
	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.dropSeq.IfExists, p.dropSeq.Name, p.dropSeq.Pos = exists, name, pos
	multiple, err := p.consumeExtraCommaNames(true)
	if err != nil {
		return err
	}
	behavior := p.acceptDropBehavior()
	p.dropSeq.Restrict = behavior == dropRestrict
	if multiple || behavior == dropCascade {
		if err := p.expectEnd(); err != nil {
			return err
		}
		if multiple {
			return p.featureNotSupportedHere("DROP SEQUENCE of multiple sequences is not supported")
		}
		return p.featureNotSupportedHere("DROP SEQUENCE CASCADE is not supported; remove dependencies explicitly")
	}
	return p.expectEnd()
}

func (p *Parser) parseSequenceOptions(allowRestart bool, stopAtRParen bool) (SequenceOptions, error) {
	var opts SequenceOptions
	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon && (!stopAtRParen || p.tok.kind != tokRParen) {
		var err error
		switch {
		case p.atKeyword(kwAs):
			if opts.HasDataType {
				return opts, p.errHere("conflicting or redundant AS option in sequence")
			}
			p.advance()
			opts.DataType, err = p.parseSequenceDataType()
			opts.HasDataType = true
		case tokenTextEqual(p.tok, "INCREMENT"):
			err = p.parseSequenceIntOption(&opts.HasIncrement, &opts.Increment, false, "INCREMENT", "INCREMENT value", kwBy)
		case tokenTextEqual(p.tok, "MINVALUE"):
			err = p.parseSequenceIntOption(&opts.HasMinValue, &opts.MinValue, opts.NoMinValue, "MINVALUE", "MINVALUE", kwNone)
		case tokenTextEqual(p.tok, "MAXVALUE"):
			err = p.parseSequenceIntOption(&opts.HasMaxValue, &opts.MaxValue, opts.NoMaxValue, "MAXVALUE", "MAXVALUE", kwNone)
		case tokenTextEqual(p.tok, "START"):
			err = p.parseSequenceIntOption(&opts.HasStart, &opts.Start, false, "START", "START value", kwWith)
		case tokenTextEqual(p.tok, "CACHE"):
			err = p.parseSequenceIntOption(&opts.HasCache, &opts.Cache, false, "CACHE", "CACHE value", kwNone)
		case tokenTextEqual(p.tok, "RESTART"):
			if !allowRestart {
				return opts, p.errHere("RESTART is only valid in ALTER SEQUENCE")
			}
			if opts.HasRestart {
				return opts, p.errHere("conflicting or redundant RESTART option in sequence")
			}
			p.advance()
			opts.HasRestart = true
			if p.acceptKeyword(kwWith) || p.tok.kind == tokNumber || p.tok.kind == tokMinus || p.tok.kind == tokPlus {
				opts.RestartValue, err = p.parseSignedInt64("RESTART value")
				opts.HasRestartValue = true
			}
		case tokenTextEqual(p.tok, "CYCLE"):
			if opts.HasCycle {
				return opts, p.errHere("conflicting or redundant CYCLE option in sequence")
			}
			p.advance()
			opts.HasCycle, opts.Cycle = true, true
		case tokenTextEqual(p.tok, "NO"):
			p.advance()
			switch {
			case tokenTextEqual(p.tok, "MINVALUE"):
				if opts.HasMinValue || opts.NoMinValue {
					return opts, p.errHere("conflicting or redundant MINVALUE option in sequence")
				}
				opts.NoMinValue = true
			case tokenTextEqual(p.tok, "MAXVALUE"):
				if opts.HasMaxValue || opts.NoMaxValue {
					return opts, p.errHere("conflicting or redundant MAXVALUE option in sequence")
				}
				opts.NoMaxValue = true
			case tokenTextEqual(p.tok, "CYCLE"):
				if opts.HasCycle {
					return opts, p.errHere("conflicting or redundant CYCLE option in sequence")
				}
				opts.HasCycle, opts.Cycle = true, false
			default:
				return opts, p.errHere("expected MINVALUE, MAXVALUE, or CYCLE after NO")
			}
			p.advance()
		case !stopAtRParen && tokenTextEqual(p.tok, "OWNED"):
			if opts.HasOwnedBy {
				return opts, p.errHere("conflicting or redundant OWNED BY option in sequence")
			}
			p.advance() // OWNED
			if err = p.expectKeyword(kwBy, "BY after OWNED"); err != nil {
				return opts, err
			}
			opts.HasOwnedBy = true
			if tokenTextEqual(p.tok, "NONE") {
				opts.OwnedByNone = true
				p.advance()
				continue
			}
			parts, err := p.parseDottedObjectName(2, 3, "a table.column target after OWNED BY")
			if err != nil {
				return opts, err
			}
			if len(parts) == 3 {
				if !equalFoldASCII(parts[0], "public") {
					return opts, p.errHere("OWNED BY schema prefix outside public is not supported")
				}
				parts = parts[1:]
			}
			opts.OwnedByTable, opts.OwnedByColumn = parts[0], parts[1]
		default:
			return opts, p.errHere("unexpected token in sequence options")
		}
		if err != nil {
			return opts, err
		}
	}
	return opts, nil
}

func (p *Parser) parseSequenceIntOption(has *bool, dst *int64, blocked bool, name, valCtx string, optionalKw keyword) error {
	if *has || blocked {
		return p.errfHere("conflicting or redundant %s option in sequence", name)
	}
	p.advance()
	if optionalKw != kwNone && p.atKeyword(optionalKw) {
		p.advance()
	}
	val, err := p.parseSignedInt64(valCtx)
	if err != nil {
		return err
	}
	*has = true
	*dst = val
	return nil
}

func (p *Parser) parseSequenceDataType() (string, error) {
	if p.tok.kind != tokIdent {
		return "", p.errHere("expected SMALLINT, INTEGER, or BIGINT after AS")
	}
	name := p.tok.text
	p.advance()
	var buf [maxTypeNameLen]byte
	switch string(foldASCII(&buf, name)) {
	case "SMALLINT", "INT2":
		return "SMALLINT", nil
	case "INTEGER", "INT", "INT4":
		return "INTEGER", nil
	case "BIGINT", "INT8":
		return "BIGINT", nil
	default:
		return "", p.errfHere("sequence type must be SMALLINT, INTEGER, or BIGINT, got %s", asciiUpper(name))
	}
}

func (p *Parser) parseSignedInt64(context string) (int64, error) {
	neg := false
	if p.tok.kind == tokMinus {
		neg = true
		p.advance()
	} else if p.tok.kind == tokPlus {
		p.advance()
	}
	if p.tok.kind != tokNumber {
		return 0, p.errfHere("expected integer for %s", context)
	}
	text := p.tok.text
	pos := p.tok.pos
	p.advance()
	if neg {
		text = "-" + text
	}
	val, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, p.errfAt(pos, "invalid 64-bit integer %q for %s", text, context)
	}
	return val, nil
}

// SequenceOptions holds parsed sequence options for CREATE SEQUENCE,
// ALTER SEQUENCE, and GENERATED ... AS IDENTITY ( ... ).
type SequenceOptions struct {
	HasDataType bool
	DataType    string // "SMALLINT", "INTEGER", or "BIGINT"

	HasIncrement bool
	Increment    int64

	HasMinValue bool
	NoMinValue  bool
	MinValue    int64

	HasMaxValue bool
	NoMaxValue  bool
	MaxValue    int64

	HasStart bool
	Start    int64

	HasRestart      bool
	HasRestartValue bool
	RestartValue    int64

	HasCache bool
	Cache    int64

	HasCycle bool
	Cycle    bool

	HasOwnedBy    bool
	OwnedByNone   bool
	OwnedByTable  string
	OwnedByColumn string
}

// CreateSequenceStmt is one parsed CREATE SEQUENCE statement.
type CreateSequenceStmt struct {
	Name        string
	IfNotExists bool
	Options     SequenceOptions
	Pos         int
}

// AlterSequenceStmt is one parsed ALTER SEQUENCE statement.
type AlterSequenceStmt struct {
	Name       string
	IfExists   bool
	Options    SequenceOptions
	HasOwnerTo bool
	OwnerTo    string
	Pos        int
}

// DropSequenceStmt is one parsed DROP SEQUENCE statement.
type DropSequenceStmt struct {
	Name     string
	IfExists bool
	Restrict bool
	Pos      int
}
