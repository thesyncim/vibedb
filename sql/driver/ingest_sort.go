package driver

import "github.com/thesyncim/vibedb-ext/txspill"

const (
	ingestSortHeader    = txspill.IngestSortHeader
	ingestSortRunBytes  = txspill.IngestSortRunBytes
	ingestSortReadBytes = txspill.IngestSortReadBytes
)

type ingestSorter = txspill.IngestSorter

var ingestKeyPrefix = txspill.IngestKeyPrefix
