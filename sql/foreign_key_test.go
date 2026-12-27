package sql

import "testing"

func TestForeignKeyCreateTableParsing(t *testing.T) {
	t.Run("column_level_and_table_level", func(t *testing.T) {
		ddl := `CREATE TABLE orders (
			id INTEGER PRIMARY KEY,
			user_id INTEGER NOT NULL CONSTRAINT fk_user REFERENCES users(id) ON DELETE CASCADE ON UPDATE RESTRICT,
			org_id INTEGER REFERENCES orgs ON DELETE SET NULL,
			region_id INTEGER,
			tenant_id INTEGER,
			CONSTRAINT fk_tenant FOREIGN KEY (tenant_id, region_id) REFERENCES tenants (id, region) ON UPDATE CASCADE ON DELETE SET DEFAULT,
			FOREIGN KEY (org_id) REFERENCES orgs (id) ON DELETE NO ACTION ON UPDATE NO ACTION
		)`
		stmt, err := ParseStatement(ddl)
		if err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
		if stmt.Kind != KindCreateTable || stmt.CreateTable == nil {
			t.Fatalf("unexpected kind %v", stmt.Kind)
		}
		fks := stmt.CreateTable.ForeignKeys
		if len(fks) != 4 {
			t.Fatalf("len(ForeignKeys) = %d, want 4", len(fks))
		}
		// 1: inline named FK
		if fks[0].Name != "fk_user" || len(fks[0].Columns) != 1 || fks[0].Columns[0].Segments[0].Key != "user_id" ||
			fks[0].RefTable != "users" || len(fks[0].RefColumns) != 1 || fks[0].RefColumns[0].Segments[0].Key != "id" ||
			fks[0].OnDelete != ReferentialCascade || fks[0].OnUpdate != ReferentialRestrict {
			t.Fatalf("fk[0] = %+v", fks[0])
		}
		// 2: inline FK omitting parent columns (defaults to parent PK)
		if fks[1].Name != "" || fks[1].RefTable != "orgs" || len(fks[1].RefColumns) != 0 ||
			fks[1].OnDelete != ReferentialSetNull || fks[1].OnUpdate != ReferentialNoAction {
			t.Fatalf("fk[1] = %+v", fks[1])
		}
		// 3: table-level composite named FK
		if fks[2].Name != "fk_tenant" || len(fks[2].Columns) != 2 ||
			fks[2].Columns[0].Segments[0].Key != "tenant_id" || fks[2].Columns[1].Segments[0].Key != "region_id" ||
			fks[2].RefTable != "tenants" || len(fks[2].RefColumns) != 2 ||
			fks[2].RefColumns[0].Segments[0].Key != "id" || fks[2].RefColumns[1].Segments[0].Key != "region" ||
			fks[2].OnDelete != ReferentialSetDefault || fks[2].OnUpdate != ReferentialCascade {
			t.Fatalf("fk[2] = %+v", fks[2])
		}
		// 4: unnamed table-level FK with NO ACTION
		if fks[3].Name != "" || fks[3].RefTable != "orgs" ||
			fks[3].OnDelete != ReferentialNoAction || fks[3].OnUpdate != ReferentialNoAction {
			t.Fatalf("fk[3] = %+v", fks[3])
		}
	})

	t.Run("duplicate_on_delete_rejected", func(t *testing.T) {
		_, err := ParseStatement(`CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p(id) ON DELETE CASCADE ON DELETE RESTRICT)`)
		if err == nil {
			t.Fatal("expected error for duplicate ON DELETE")
		}
	})

	t.Run("duplicate_on_update_rejected", func(t *testing.T) {
		_, err := ParseStatement(`CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p(id) ON UPDATE CASCADE ON UPDATE SET NULL)`)
		if err == nil {
			t.Fatal("expected error for duplicate ON UPDATE")
		}
	})
}

func TestAlterTableForeignKeyParsing(t *testing.T) {
	t.Run("add_named_fk", func(t *testing.T) {
		stmt, err := ParseStatement(`ALTER TABLE child ADD CONSTRAINT fk_c_p FOREIGN KEY (a, b) REFERENCES parent (x, y) ON DELETE CASCADE ON UPDATE SET NULL`)
		if err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
		if stmt.Kind != KindAlterTable || stmt.AlterTable == nil {
			t.Fatalf("unexpected stmt: %+v", stmt)
		}
		alt := stmt.AlterTable
		if alt.Action != AlterAddConstraint || alt.Table != "child" || alt.ForeignKey == nil {
			t.Fatalf("unexpected alter: %+v", alt)
		}
		fk := alt.ForeignKey
		if fk.Name != "fk_c_p" || len(fk.Columns) != 2 || len(fk.RefColumns) != 2 ||
			fk.RefTable != "parent" || fk.OnDelete != ReferentialCascade || fk.OnUpdate != ReferentialSetNull {
			t.Fatalf("unexpected fk: %+v", fk)
		}
	})

	t.Run("add_unnamed_fk", func(t *testing.T) {
		stmt, err := ParseStatement(`ALTER TABLE child ADD FOREIGN KEY (pid) REFERENCES parent ON DELETE RESTRICT`)
		if err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
		fk := stmt.AlterTable.ForeignKey
		if fk == nil || fk.Name != "" || fk.RefTable != "parent" || len(fk.RefColumns) != 0 || fk.OnDelete != ReferentialRestrict {
			t.Fatalf("unexpected fk: %+v", fk)
		}
	})

	t.Run("drop_constraint", func(t *testing.T) {
		stmt, err := ParseStatement(`ALTER TABLE child DROP CONSTRAINT IF EXISTS fk_c_p`)
		if err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
		if stmt.AlterTable.Action != AlterDropConstraint || !stmt.AlterTable.IfExists || stmt.AlterTable.NewName != "fk_c_p" {
			t.Fatalf("unexpected alter drop constraint: %+v", stmt.AlterTable)
		}
	})

	t.Run("rename_constraint", func(t *testing.T) {
		stmt, err := ParseStatement(`ALTER TABLE child RENAME CONSTRAINT fk_c_p TO fk_child_parent`)
		if err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
		if stmt.AlterTable.Action != AlterRenameConstraint || stmt.AlterTable.Table != "child" ||
			stmt.AlterTable.OldName != "fk_c_p" || stmt.AlterTable.NewName != "fk_child_parent" {
			t.Fatalf("unexpected alter rename constraint: %+v", stmt.AlterTable)
		}
		if _, err := ParseStatement(`ALTER TABLE child RENAME CONSTRAINT fk_c_p fk_child_parent`); err == nil {
			t.Fatal("expected syntax error when TO is missing in RENAME CONSTRAINT")
		}
	})
}

func TestDropTableCascadeRestrictParsing(t *testing.T) {
	var p Parser
	var stmt Statement

	if err := p.ParseStatement(&stmt, `DROP TABLE parent CASCADE`); err != nil {
		t.Fatalf("DROP TABLE CASCADE: %v", err)
	}
	if stmt.Kind != KindDropTable || stmt.DropTable == nil || stmt.DropTable.Table != "parent" || !stmt.DropTable.Cascade {
		t.Fatalf("unexpected DROP TABLE CASCADE: %+v", stmt.DropTable)
	}

	if err := p.ParseStatement(&stmt, `DROP TABLE IF EXISTS parent RESTRICT`); err != nil {
		t.Fatalf("DROP TABLE RESTRICT: %v", err)
	}
	if stmt.Kind != KindDropTable || stmt.DropTable == nil || !stmt.DropTable.IfExists || stmt.DropTable.Cascade {
		t.Fatalf("unexpected DROP TABLE RESTRICT: %+v", stmt.DropTable)
	}

	// Ensure Parser reuse resets Cascade.
	if err := p.ParseStatement(&stmt, `DROP TABLE parent`); err != nil {
		t.Fatalf("DROP TABLE plain: %v", err)
	}
	if stmt.DropTable.Cascade {
		t.Fatalf("Cascade leaked across parser reuse: %+v", stmt.DropTable)
	}
}

func TestForeignKeyColumnConstraintNameDoesNotLeak(t *testing.T) {
	stmt, err := ParseStatement(`CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER CONSTRAINT nn_pid NOT NULL REFERENCES p(id))`)
	if err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	if len(stmt.CreateTable.ForeignKeys) != 1 {
		t.Fatalf("ForeignKeys len = %d, want 1", len(stmt.CreateTable.ForeignKeys))
	}
	if got := stmt.CreateTable.ForeignKeys[0].Name; got != "" {
		t.Fatalf("FK name = %q, want empty (should not inherit NOT NULL constraint name)", got)
	}
}

func TestCompositePrimaryKeyDoesNotAliasForeignKeyOnParserReuse(t *testing.T) {
	var p Parser
	var stmt Statement
	if err := p.ParseStatement(&stmt, `CREATE TABLE fk_pair_parent (a INTEGER, b INTEGER, PRIMARY KEY (a, b))`); err != nil {
		t.Fatalf("parse parent: %v", err)
	}
	if err := p.ParseStatement(&stmt, `CREATE TABLE fk_pair_child (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, FOREIGN KEY (a, b) REFERENCES fk_pair_parent (a, b))`); err != nil {
		t.Fatalf("parse child: %v", err)
	}
	if len(stmt.CreateTable.PrimaryKey) != 1 || stmt.CreateTable.PrimaryKey[0].Spec() != "id" {
		t.Fatalf("child primary key = %+v, want [id]", stmt.CreateTable.PrimaryKey)
	}
	if len(stmt.CreateTable.Columns) != 3 || stmt.CreateTable.Columns[1].Required {
		t.Fatalf("child column a mutated by FK parsing: %+v", stmt.CreateTable.Columns)
	}
}
