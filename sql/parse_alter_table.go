package sql

// ALTER TABLE parsing.

func (p *Parser) parseAlterTableBody() error {
	p.alter = AlterTableStmt{}
	p.ddlPaths.rewind()
	p.ddlAlterOps = p.ddlAlterOps[:0]
	if exists, err := p.parseIfExists(); err != nil {
		return err
	} else if exists {
		p.alter.TableIfExists = true
		p.alter.IfExists = true
	}
	if tokenTextEqual(p.tok, "ONLY") {
		p.alter.Only = true
		p.advance()
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.alter.Table, p.alter.Pos = name, pos
	p.out = &p.sel
	*p.out = SelectStmt{}
	p.beginFilter(name, pos)

	if tokenTextEqual(p.tok, "RENAME") {
		op, err := p.parseAlterRenameOp()
		if err != nil {
			return err
		}
		p.alter.inlineAction[0] = op
		p.alter.Actions = p.alter.inlineAction[:1]
		p.mirrorPrimaryAlterOp(op)
		if err := p.expectEnd(); err != nil {
			return err
		}
		return p.resolveDefinitionPaths()
	}

	var actions []AlterTableOp
	for {
		if tokenTextEqual(p.tok, "RENAME") {
			return p.errHere("ALTER TABLE RENAME cannot be combined with other actions")
		}
		op, err := p.parseAlterTableOp()
		if err != nil {
			return err
		}
		if len(actions) == 0 {
			p.alter.inlineAction[0] = op
			actions = p.alter.inlineAction[:1]
		} else {
			if len(actions) == 1 {
				// Detach from inlineAction[0] before growing in the reusable slab.
				grown := append(p.ddlAlterOps[:0], actions[0])
				actions = grown
			}
			actions = append(actions, op)
			p.ddlAlterOps = actions
			if len(actions) > maxClauseItems {
				return p.errfAt(op.Pos, "ALTER TABLE may contain at most %d actions", maxClauseItems)
			}
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.alter.Actions = actions
	p.mirrorPrimaryAlterOp(actions[0])
	if err := p.expectEnd(); err != nil {
		return err
	}
	return p.resolveDefinitionPaths()
}

func (p *Parser) mirrorPrimaryAlterOp(op AlterTableOp) {
	p.alter.Action = op.Action
	p.alter.Column = op.Column
	p.alter.ForeignKey = op.ForeignKey
	p.alter.Exclude = op.Exclude
	p.alter.PrimaryKey = op.PrimaryKey
	p.alter.UniqueColumns = op.UniqueColumns
	p.alter.OldName = op.OldName
	p.alter.NewName = op.NewName
	p.alter.UsingExpr = op.UsingExpr
	p.alter.UsingSQL = op.UsingSQL
	p.alter.PartitionChild = op.PartitionChild
	p.alter.PartitionBound = op.PartitionBound
	p.alter.ExpireBefore = op.ExpireBefore
	p.alter.IfNotExists = op.IfNotExists
	p.alter.IfExists = p.alter.TableIfExists || op.IfExists
}

func (p *Parser) parseAlterRenameOp() (AlterTableOp, error) {
	op := AlterTableOp{Pos: p.tok.pos}
	p.advance() // RENAME
	if tokenTextEqual(p.tok, "TO") {
		p.advance()
		newTable, _, err := p.parseTableName()
		if err != nil {
			return op, err
		}
		op.Action = AlterRenameTable
		op.NewName = newTable
		return op, nil
	}
	if tokenTextEqual(p.tok, "CONSTRAINT") {
		p.advance()
		oldName, err := p.parseAliasName("a constraint name")
		if err != nil {
			return op, err
		}
		if !tokenTextEqual(p.tok, "TO") {
			return op, p.errHere("expected TO in RENAME CONSTRAINT")
		}
		p.advance()
		newName, err := p.parseAliasName("a new constraint name")
		if err != nil {
			return op, err
		}
		op.Action = AlterRenameConstraint
		op.OldName = oldName
		op.NewName = newName
		return op, nil
	}
	if tokenTextEqual(p.tok, "COLUMN") {
		p.advance()
	}
	colPos := p.tok.pos
	path, err := p.parsePath(false)
	if err != nil {
		return op, err
	}
	if !tokenTextEqual(p.tok, "TO") {
		return op, p.errHere("expected TO in RENAME COLUMN")
	}
	p.advance()
	newCol, err := p.parseAliasName("a new column name")
	if err != nil {
		return op, err
	}
	op.Action = AlterRenameColumn
	op.Column = ColumnDef{Path: path, Pos: colPos}
	op.NewName = newCol
	return op, nil
}

func (p *Parser) parseAlterTableOp() (AlterTableOp, error) {
	op := AlterTableOp{Pos: p.tok.pos}
	switch {
	case tokenTextEqual(p.tok, "ADD"):
		p.advance()
		if tokenTextEqual(p.tok, "CONSTRAINT") {
			p.advance()
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return op, err
			}
			return p.parseAlterAddConstraintOp(op.Pos, cname)
		}
		if p.atKeyword(kwPrimary) || p.atKeyword(kwUnique) || tokenTextEqual(p.tok, "CHECK") || tokenTextEqual(p.tok, "FOREIGN") || tokenTextEqual(p.tok, "EXCLUDE") {
			return p.parseAlterAddConstraintOp(op.Pos, "")
		}
		if tokenTextEqual(p.tok, "COLUMN") {
			p.advance()
		}
		exists, err := p.parseIfNotExists()
		if err != nil {
			return op, err
		}
		op.Action = AlterAddColumn
		op.IfNotExists = exists
		column, err := p.parseColumnDef()
		if err != nil {
			return op, err
		}
		if column.PrimaryKey {
			return op, p.errAt(column.Pos, "ALTER TABLE cannot add a PRIMARY KEY: changing document identity requires a separately coordinated table migration")
		}
		op.Column = column
		return op, nil

	case p.atKeyword(kwDrop):
		p.advance()
		if tokenTextEqual(p.tok, "CONSTRAINT") {
			p.advance()
			exists, err := p.parseIfExists()
			if err != nil {
				return op, err
			}
			op.IfExists = exists
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return op, err
			}
			op.Action = AlterDropConstraint
			op.NewName = cname
			_ = p.acceptDropBehavior()
			return op, nil
		}
		if tokenTextEqual(p.tok, "COLUMN") {
			p.advance()
		}
		exists, err := p.parseIfExists()
		if err != nil {
			return op, err
		}
		op.IfExists = exists
		colPos := p.tok.pos
		path, err := p.parsePath(false)
		if err != nil {
			return op, err
		}
		if p.acceptDropBehavior() == dropCascade {
			return op, p.featureNotSupportedHere("ALTER TABLE DROP COLUMN CASCADE is not supported")
		}
		op.Action = AlterDropColumn
		op.Column = ColumnDef{Path: path, Pos: colPos}
		return op, nil

	case tokenTextEqual(p.tok, "ALTER"):
		p.advance()
		if tokenTextEqual(p.tok, "COLUMN") {
			p.advance()
		}
		colPos := p.tok.pos
		path, err := p.parsePath(false)
		if err != nil {
			return op, err
		}
		op.Column = ColumnDef{Path: path, Pos: colPos}
		switch {
		case p.atKeyword(kwSet):
			p.advance()
			if p.atKeyword(kwNot) {
				p.advance()
				if err := p.expectKeyword(kwNull, "NULL after SET NOT"); err != nil {
					return op, err
				}
				op.Action = AlterSetNotNull
			} else if p.atKeyword(kwDefault) {
				p.advance()
				if err := p.parseDefaultExpr(&op.Column); err != nil {
					return op, err
				}
				op.Action = AlterSetDefault
			} else if tokenTextEqual(p.tok, "DATA") {
				p.advance()
				if !tokenTextEqual(p.tok, "TYPE") {
					return op, p.errHere("expected TYPE after SET DATA")
				}
				if err := p.parseAlterSetType(&op); err != nil {
					return op, err
				}
			} else {
				return op, p.errHere("expected NOT NULL, DEFAULT, or DATA TYPE after SET")
			}
		case p.atKeyword(kwDrop):
			p.advance()
			if p.atKeyword(kwNot) {
				p.advance()
				if err := p.expectKeyword(kwNull, "NULL after DROP NOT"); err != nil {
					return op, err
				}
				op.Action = AlterDropNotNull
			} else if p.atKeyword(kwDefault) {
				p.advance()
				op.Action = AlterDropDefault
			} else {
				return op, p.errHere("expected NOT NULL or DEFAULT after DROP")
			}
		case tokenTextEqual(p.tok, "TYPE"):
			if err := p.parseAlterSetType(&op); err != nil {
				return op, err
			}
		default:
			return op, p.errHere("expected SET, DROP, or TYPE after ALTER COLUMN")
		}
		return op, nil

	case tokenTextEqual(p.tok, "OWNER"):
		p.advance() // OWNER
		if err := p.expectKeyword(kwTo, "TO after OWNER"); err != nil {
			return op, err
		}
		owner, err := p.parseOwnerRoleTarget()
		if err != nil {
			return op, err
		}
		op.Action = AlterOwnerTo
		op.NewName = owner
		return op, nil

	case tokenTextEqual(p.tok, "ATTACH"):
		p.advance() // ATTACH
		if !tokenTextEqual(p.tok, "PARTITION") {
			return op, p.errHere("expected PARTITION after ATTACH")
		}
		p.advance() // PARTITION
		child, _, err := p.parseTableName()
		if err != nil {
			return op, err
		}
		spec, err := p.parseForValuesClause(p.alter.Table)
		if err != nil {
			return op, err
		}
		op.Action = AlterAttachPartition
		op.PartitionChild = child
		op.PartitionBound = spec
		return op, nil

	case tokenTextEqual(p.tok, "DETACH"):
		p.advance() // DETACH
		if !tokenTextEqual(p.tok, "PARTITION") {
			return op, p.errHere("expected PARTITION after DETACH")
		}
		p.advance() // PARTITION
		child, _, err := p.parseTableName()
		if err != nil {
			return op, err
		}
		if tokenTextEqual(p.tok, "CONCURRENTLY") {
			p.advance()
		}
		op.Action = AlterDetachPartition
		op.PartitionChild = child
		return op, nil

	case tokenTextEqual(p.tok, "EXPIRE"):
		p.advance() // EXPIRE
		if !tokenTextEqual(p.tok, "PARTITIONS") && !tokenTextEqual(p.tok, "PARTITION") {
			return op, p.errHere("expected PARTITIONS after EXPIRE")
		}
		p.advance() // PARTITIONS
		op.Action = AlterExpirePartitions
		if tokenTextEqual(p.tok, "BEFORE") {
			p.advance() // BEFORE
			cutoff, err := p.parsePartitionCutoffExpr()
			if err != nil {
				return op, err
			}
			op.ExpireBefore = cutoff
		}
		return op, nil

	case tokenTextEqual(p.tok, "SEAL"):
		p.advance() // SEAL
		op.Action = AlterSeal
		return op, nil

	case tokenTextEqual(p.tok, "ENABLE"), tokenTextEqual(p.tok, "DISABLE"):
		p.advance() // ENABLE / DISABLE
		if tokenTextEqual(p.tok, "REPLICA") || tokenTextEqual(p.tok, "ALWAYS") {
			p.advance()
		}
		if !tokenTextEqual(p.tok, "TRIGGER") {
			return op, p.featureNotSupportedHere("ALTER TABLE ENABLE/DISABLE is not supported")
		}
		p.advance() // TRIGGER
		if p.atKeyword(kwAll) || tokenTextEqual(p.tok, "USER") {
			p.advance()
		} else {
			if _, err := p.parseAliasName("trigger name"); err != nil {
				return op, err
			}
		}
		// An accepted directive would claim enforcement that no mutation
		// path implements. Reject the entire ALTER before catalog execution.
		return op, p.featureNotSupportedHere("ALTER TABLE ENABLE/DISABLE TRIGGER is not supported")

	default:
		return op, p.featureNotSupportedHere("ALTER TABLE supports ADD, DROP, ALTER COLUMN, RENAME, OWNER TO, ATTACH/DETACH PARTITION, EXPIRE PARTITIONS, and SEAL")
	}
}

func (p *Parser) parseAlterSetType(op *AlterTableOp) error {
	p.advance() // TYPE
	kind, _, exactNumeric, sqlType, vectorDim, err := p.parseColumnTypeWithSerial()
	if err != nil {
		return err
	}
	op.Action = AlterSetType
	op.Column.Type = kind
	op.Column.ExactNumeric = exactNumeric
	op.Column.SQLType = sqlType
	op.Column.VectorDim = vectorDim
	if !p.atKeyword(kwUsing) {
		return nil
	}
	p.advance()
	usingStart := p.tok.pos
	usingExpr, err := p.parseScalarExpression(scalarSelect)
	if err != nil {
		return err
	}
	op.UsingExpr = usingExpr
	op.UsingSQL = p.trimmedSlice(usingStart, p.tok.pos)
	return nil
}

func (p *Parser) parseAlterAddConstraintOp(pos int, constraintName string) (AlterTableOp, error) {
	op := AlterTableOp{
		Action:  AlterAddConstraint,
		NewName: constraintName,
		Pos:     pos,
	}
	switch {
	case p.atKeyword(kwPrimary):
		pkPaths, err := p.parsePrimaryKeyList(nil)
		if err != nil {
			return op, err
		}
		op.PrimaryKey = pkPaths
	case p.atKeyword(kwUnique):
		uPaths, err := p.parseColumnPathList("UNIQUE")
		if err != nil {
			return op, err
		}
		op.UniqueColumns = uPaths
	case tokenTextEqual(p.tok, "CHECK"):
		chk, chkSQL, err := p.parseCheckConstraint()
		if err != nil {
			return op, err
		}
		op.Column.CheckExpr = chk
		op.Column.CheckSQL = chkSQL
	case tokenTextEqual(p.tok, "FOREIGN"):
		fk, err := p.parseForeignKeyConstraint(constraintName)
		if err != nil {
			return op, err
		}
		op.ForeignKey = &fk
	case tokenTextEqual(p.tok, "EXCLUDE"):
		ex, err := p.parseExcludeConstraint(constraintName)
		if err != nil {
			return op, err
		}
		op.Exclude = &ex
	default:
		return op, p.errHere("expected PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY, or EXCLUDE in ADD CONSTRAINT")
	}
	return op, nil
}
