package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func t2aStoreOps(db *Database) sqldriver.DriverStoreOps {
	ops, _ := db.StoreOps()
	return ops
}

func t2aTableHost(ops sqldriver.DriverStoreOps, name string) sqldriver.TableHost {
	th, _ := ops.LookupTableHost(name)
	return th
}

type t2aTableHostAdapter struct {
	sqldriver.TableHost
	primary vibejson.CompiledPointer
}

func (h t2aTableHostAdapter) Primary() vibejson.CompiledPointer { return h.primary }

func t2aValidatorTable(meta *tableMeta, schema *store.Schema, primary vibejson.CompiledPointer) sqldriver.TableHost {
	return t2aTableHostAdapter{
		TableHost: sqldriver.AsTableHost(sqldriver.NewStagingTable(meta, schema, nil, nil)),
		primary:   primary,
	}
}
