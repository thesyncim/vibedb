package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
)

// truncateTableStorageLockedContext is the storage cutover seam for TRUNCATE.
func (d *database) truncateTableStorageLockedContext(
	ctx context.Context,
	name string,
) error {
	t, ok := d.tables.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if childTable, fkName := d.firstReferencingForeignKeyLocked(name, true); childTable != "" {
		return fmt.Errorf(
			"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
			ErrDependentObjects, name, fkName, childTable,
		)
	}
	if err := d.replaceTableStorageLockedContext(
		ctx, name, t.meta.Indexes, t.schema, false,
	); err != nil {
		return err
	}
	d.hnswOnTruncateTableLocked(name, d.tables.get(name))
	d.sidecarsOnTruncateTableLocked(name, d.tables.get(name))
	return nil
}

func expandNamedValuesForOrder(args []sqldriver.NamedValue, order []int, expectedInputs int) ([]sqldriver.NamedValue, error) {
	if len(args) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(args))
	}
	if len(order) == 0 {
		return args, nil
	}
	if err := validateOrderedNamedArgs(args); err != nil {
		return nil, err
	}
	expanded := make([]sqldriver.NamedValue, len(order))
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(args) {
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(args))
		}
		expanded[i] = sqldriver.NamedValue{
			Ordinal: i + 1,
			Value:   normalizeDriverParamValue(args[paramNum-1].Value),
		}
	}
	return expanded, nil
}
