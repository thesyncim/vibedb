module github.com/thesyncim/vibedb/integration/pgcompat

go 1.27

require (
	github.com/thesyncim/vibedb v0.0.0
	github.com/thesyncim/vibejson v0.12.0
	github.com/thesyncim/vibekit v0.10.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.28 // indirect
	github.com/thesyncim/vibecodec v0.13.10 // indirect
	github.com/thesyncim/vibedb-corpus v0.3.1 // indirect
	github.com/thesyncim/vibedb-ext v0.12.7 // indirect
	github.com/thesyncim/vibeexpr v0.6.2 // indirect
	github.com/thesyncim/vibegraph v0.4.0 // indirect
	github.com/thesyncim/vibemem v0.5.0 // indirect
	github.com/thesyncim/vibetin v0.4.0 // indirect
	github.com/thesyncim/vibevec v0.2.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace github.com/thesyncim/vibedb => ../..
