package storeio

import "github.com/thesyncim/vibecodec/vcs1"

// VCS1 re-exports github.com/thesyncim/vibecodec/vcs1 using zero-overhead type
// aliases and direct inlineable function wrappers.

const (
	vcs1HdrLen   = 32
	vcs1CRCLen   = 4
	vcs1MaxCols  = 1024
	vcs1MaxCorrs = 4096

	VCS1HLLPrecision = vcs1.VCS1HLLPrecision
	VCS1HLLRegs      = vcs1.VCS1HLLRegs
	VCS1ExactNDVCap  = vcs1.VCS1ExactNDVCap
	VCS1MaxBuckets   = vcs1.VCS1MaxBuckets
	VCS1MaxMCV       = vcs1.VCS1MaxMCV

	VCS1FlagHasMinMax = vcs1.VCS1FlagHasMinMax
	VCS1FlagHasHLL    = vcs1.VCS1FlagHasHLL
	VCS1FlagHasHist   = vcs1.VCS1FlagHasHist
	VCS1FlagExactNDV  = vcs1.VCS1FlagExactNDV

	VCS1CorrFlagVCD1 = vcs1.VCS1CorrFlagVCD1
	VCS1CorrFlagVFD1 = vcs1.VCS1CorrFlagVFD1
)

type VCS1Kind = vcs1.VCS1Kind

const (
	VCS1KindInt64   = vcs1.VCS1KindInt64
	VCS1KindFloat64 = vcs1.VCS1KindFloat64
	VCS1KindString  = vcs1.VCS1KindString
	VCS1KindBool    = vcs1.VCS1KindBool
)

var ErrVCS1Corrupt = vcs1.ErrVCS1Corrupt

type (
	VCS1Bucket     = vcs1.VCS1Bucket
	VCS1MCV        = vcs1.VCS1MCV
	VCS1CorrEntry  = vcs1.VCS1CorrEntry
	VCS1HLL        = vcs1.VCS1HLL
	VCS1ColumnView = vcs1.VCS1ColumnView
	VCS1StatsView  = vcs1.VCS1StatsView
	VCS1ColSpec    = vcs1.VCS1ColSpec
	VCS1Builder    = vcs1.VCS1Builder
)

func VCS1OrderKeyInt64(v int64) uint64     { return vcs1.VCS1OrderKeyInt64(v) }
func VCS1OrderKeyFloat64(v float64) uint64 { return vcs1.VCS1OrderKeyFloat64(v) }
func VCS1OrderKeyBool(v bool) uint64       { return vcs1.VCS1OrderKeyBool(v) }
func VCS1OrderKeyString(s string) uint64   { return vcs1.VCS1OrderKeyString(s) }
func VCS1HashString(s string) uint64       { return vcs1.VCS1HashString(s) }
func VCS1PrefixBounds(pfx string) (uint64, uint64, bool) {
	return vcs1.VCS1PrefixBounds(pfx)
}
func OpenVCS1Into(raw []byte, dst *VCS1StatsView) error {
	return vcs1.OpenVCS1Into(raw, dst)
}
