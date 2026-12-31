module github.com/thesyncim/vibedb/bench

go 1.27

replace github.com/thesyncim/vibedb => ..

// Temporary local replace pointing to vibeexpr perf/jit-codegen-sota until tagged/pushed.
replace github.com/thesyncim/vibeexpr => /Users/thesyncim/GolandProjects/vibedb-handoff/wt/vibeexpr-jit-sota

require (
	github.com/pierrec/lz4/v4 v4.1.28
	github.com/thesyncim/vibecodec v0.13.10
	github.com/thesyncim/vibedb v0.0.0
	github.com/thesyncim/vibedb-ext v0.12.7
	github.com/thesyncim/vibeexpr v0.7.0
	github.com/thesyncim/vibekit v0.10.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/thesyncim/vibedb-corpus v0.3.1 // indirect
	github.com/thesyncim/vibegraph v0.4.0 // indirect
	github.com/thesyncim/vibejson v0.12.0 // indirect
	github.com/thesyncim/vibemem v0.5.0 // indirect
	github.com/thesyncim/vibetin v0.4.0 // indirect
	github.com/thesyncim/vibevec v0.2.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)
