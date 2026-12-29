package storeio

import (
	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/structuralfsst"
)

var (
	countStructuralRangeU32Impl = structural.CountRangeU32
	fsstNextEscapeImpl          = structuralfsst.NextEscape
)
