module github.com/thesyncim/vibedb/integration/pgclient

go 1.27

require (
	github.com/jackc/pgx/v5 v5.10.0
	github.com/lib/pq v1.12.3
	github.com/thesyncim/vibedb v0.0.0
	github.com/thesyncim/vibekit v0.6.0
	github.com/uptrace/bun v1.2.18
	github.com/uptrace/bun/dialect/pgdialect v1.2.18
	github.com/uptrace/bun/driver/pgdriver v1.2.18
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jinzhu/inflection v1.0.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.28 // indirect
	github.com/puzpuzpuz/xsync/v3 v3.5.1 // indirect
	github.com/thesyncim/vibecodec v0.8.0 // indirect
	github.com/thesyncim/vibedb-corpus v0.3.1 // indirect
	github.com/thesyncim/vibedb-ext v0.6.0 // indirect
	github.com/thesyncim/vibeexpr v0.3.0 // indirect
	github.com/thesyncim/vibegraph v0.4.0 // indirect
	github.com/thesyncim/vibejson v0.12.0 // indirect
	github.com/thesyncim/vibemem v0.3.0 // indirect
	github.com/thesyncim/vibetin v0.3.0 // indirect
	github.com/thesyncim/vibevec v0.2.0 // indirect
	github.com/tmthrgd/go-hex v0.0.0-20190904060850-447a3041c3bc // indirect
	github.com/vmihailenco/msgpack/v5 v5.4.1 // indirect
	github.com/vmihailenco/tagparser/v2 v2.0.0 // indirect
	go.etcd.io/raft/v3 v3.7.0 // indirect
	go.opentelemetry.io/otel v1.40.0 // indirect
	go.opentelemetry.io/otel/trace v1.40.0 // indirect
	golang.org/x/crypto v0.48.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.34.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
	mellium.im/sasl v0.3.2 // indirect
)

replace github.com/thesyncim/vibedb => ../..
