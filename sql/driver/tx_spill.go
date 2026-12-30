package driver

import (
	"os"

	"github.com/thesyncim/vibedb-ext/txspill"
)

const (
	txSpillSupported       = txspill.Supported
	txSpillSuffix          = txspill.Suffix
	txSpillEntryBytes      = txspill.EntryBytes
	txSpillEntryBase       = txspill.EntryBase
	txSpillSlotBytes       = txspill.SlotBytes
	txSpillMinSlots        = txspill.MinSlots
	txSpillDataMin         = txspill.DataMin
	txSpillDataMax         = txspill.DataMax
	txSpillAlign           = txspill.Align
	txSpillFlagRemove      = txspill.FlagRemove
	txSpillFlagExisted     = txspill.FlagExisted
	txSpillHeapBytesPerKey = txspill.HeapBytesPerKey
	maxInt                 = int(^uint(0) >> 1)
	maxInt64               = 1<<63 - 1
)

type (
	txSpill        = txspill.Spill
	txSpillSet     = txspill.Set
	txSpillRegion  = txspill.Region
	txSpillEntry   = txspill.Entry
	txSpillMapping = txspill.Mapping
)

var (
	errSpilledWriteSetClone = txspill.ErrSpilledWriteSetClone
	openTxSpill             = txspill.Open
	removeStaleTxSpills     = txspill.RemoveStale
	alignSpill              = txspill.AlignSize
	entryLocation           = txspill.EntryLocation
	spillFlags              = txspill.SpillFlags
	txSpillPath             = txspill.SpillPath
	DrainSpillAddressPool   = txspill.DrainSpillAddressPool
)

func punchSpill(file *os.File, off, length uint64) error {
	return txspill.PunchSpill(file, off, length)
}

const (
	ingestSpoolBuffer   = txspill.IngestSpoolBuffer
	ingestSortHeader    = txspill.IngestSortHeader
	ingestSortRunBytes  = txspill.IngestSortRunBytes
	ingestSortReadBytes = txspill.IngestSortReadBytes
)

type (
	ingestSpool  = txspill.IngestSpool
	ingestSorter = txspill.IngestSorter
)

var ingestKeyPrefix = txspill.IngestKeyPrefix
