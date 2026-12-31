module github.com/thesyncim/vibedb

go 1.27

require (
	github.com/pierrec/lz4/v4 v4.1.28
	github.com/thesyncim/vibecodec v0.13.10
	github.com/thesyncim/vibedb-corpus v0.3.1
	github.com/thesyncim/vibedb-ext v0.12.7
	github.com/thesyncim/vibeexpr v0.7.0
	github.com/thesyncim/vibegraph v0.4.0
	github.com/thesyncim/vibejson v0.12.0
	github.com/thesyncim/vibekit v0.10.0
	github.com/thesyncim/vibemem v0.5.0
	github.com/thesyncim/vibetin v0.4.0
	github.com/thesyncim/vibevec v0.2.0
	golang.org/x/sys v0.51.0
)

require github.com/cespare/xxhash/v2 v2.3.0 // indirect

// Temporary local replace pointing to vibeexpr perf/jit-codegen-sota until tagged/pushed.
replace github.com/thesyncim/vibeexpr => /Users/thesyncim/GolandProjects/vibedb-handoff/wt/vibeexpr-jit-sota
