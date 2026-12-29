# Security policy

[Overview](README.md) · [Documentation](docs/README.md) · [Security model](docs/design/security.md)

## Supported versions and reporting

VibeDB is in development. Fixes land on `main` and there is no release
support window. Isolate evaluation deployments, keep an independent copy
of your data and check [compatibility](docs/status.md) before upgrading.

**Keep vulnerability details private.** Open a public issue asking for
a private reporting channel. A message such as “I’d like to report a
security issue privately. How can I reach the maintainers?” is enough.

After the maintainers provide a private channel, send the affected commit,
Go version, operating system, filesystem, impact and smallest reproducer.
Remove credentials, private keys and customer data from every attachment.
Even a newly created development cluster directory contains secrets.

## Trust boundaries

### Local files and embedded sessions

Opening an embedded database with `vibedb`, `query` or `sql/driver` starts
no network listener. The host application controls access, authentication,
file permissions and backups. Writer locks coordinate cooperating VibeDB
processes. Protect the entire directory, including journals and `txn.vtm`,
from untrusted writers.

### Network listeners

| Surface | What to configure |
| --- | --- |
| Service connections | Require mutual TLS 1.3, the binary NodeID in a critical X.509 extension, separate ALPN values by service class and explicit capability policies. DNS and common names do not identify a node. |
| Gateway PostgreSQL listener | Outside loopback the gateway requires both `PGTLSConfig` and `PGUsers` with SCRAM-SHA-256. |
| Embedded `pgwire.Server` | Check the bind address yourself. For any non-loopback listener, set `RequireTLS: true` and use `pgwire.SCRAM(...)`. |
| Native Go sessions | Authenticate and protect the connection before handing it to the [native session API](docs/api/sql.md#native-remote-sessions). |

Keep `-dev-plaintext-loopback`, `-pg-dev-listen` and `pgwire.Trust()` on
isolated loopback interfaces. They allow unauthenticated access. A proxy
or port forward can expose that access to other machines.

### Credentials and rotation

Restrict access to TLS private keys and roots, `authorization-policy.vibejson`,
`wal-key-source`, `durable-ack-key`, route seeds, session journals, backup
repositories and temporary Kind bootstrap directories.

Rotation revokes streams from the previous credential generation. A write
may have committed before the stream closed. For an
[exactly-once retry](docs/design/exactly-once-writes.md#retry-contract),
reuse the original request identity and bytes.

## Source map

- [Service TLS](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/servicetls), [authorization](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/serviceauthz) and [Raft identity](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/identity.go)
- [PostgreSQL server](pgwire/server.go) and [SCRAM](pgwire/scram.go)
- [Cluster security model](docs/design/security.md)
