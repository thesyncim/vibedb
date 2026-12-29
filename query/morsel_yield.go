package query

import "github.com/thesyncim/vibekit/hyperexec"

const defaultContinuationQueueCap = 64

type (
	CooperativeYield  = hyperexec.CooperativeYield
	ContinuationQueue = hyperexec.ContinuationQueue
)
