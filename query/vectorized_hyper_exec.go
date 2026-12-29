package query

import "github.com/thesyncim/vibekit/hyperexec"

const hyperDefaultRadixThreshold = hyperexec.DefaultRadixThreshold

var (
	ErrHyperInputMismatch = hyperexec.ErrHyperInputMismatch
	ErrHyperRowIDOverflow = hyperexec.ErrHyperRowIDOverflow
)

type HyperConfig = hyperexec.HyperConfig
