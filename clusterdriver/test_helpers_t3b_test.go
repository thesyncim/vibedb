package clusterdriver

import (
	"errors"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	t3bIndexMethodTin                 = "tin"
	t3bMaxCatalogTableNameBytes       = 1<<16 - 1
	t3bMaxShardStoreIdentityJSONBytes = 2*(6*t3bMaxCatalogTableNameBytes+2) + 256
)

func t3bTableDurableOptions(meta *tableMeta) durable.Options {
	return sqldriver.AsTableHost(sqldriver.NewStagingTable(meta, nil, nil, nil)).DurableOptions()
}

func t3bTableLocalIndexes(meta *tableMeta) []store.IndexDefinition {
	return replicatedApplyLocalIndexes(sqldriver.AsTableHost(sqldriver.NewStagingTable(meta, nil, nil, nil)))
}

func t3bCheckCatalogSize(catalog catalogFile) error {
	if catalogGetShardStoreFence(catalog.CatalogHost()) != nil &&
		catalogGetShardStore(catalog.CatalogHost()) == nil {
		return errors.New("vibedb: shard store fence without identity")
	}
	_, err := sqldriver.CatalogSizeUpperBound(catalog)
	return err
}
