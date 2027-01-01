module github.com/thesyncim/vibedb/integration/pgcompat

go 1.27

require (
	github.com/thesyncim/vibedb v0.0.0
	github.com/thesyncim/vibejson v0.12.1
	github.com/thesyncim/vibekit v0.11.1
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.35 // indirect
	github.com/thesyncim/vibecodec v0.16.5 // indirect
	github.com/thesyncim/vibedb-corpus v0.3.4 // indirect
	github.com/thesyncim/vibedb-ext v0.12.18 // indirect
	github.com/thesyncim/vibeexpr v0.11.1 // indirect
	github.com/thesyncim/vibegraph v0.4.2 // indirect
	github.com/thesyncim/vibemem v0.6.3 // indirect
	github.com/thesyncim/vibetin v0.4.2 // indirect
	github.com/thesyncim/vibevec v0.3.2 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace github.com/thesyncim/vibedb => ../..
