# Security policy

Keep evaluation deployments isolated and retain an independent copy of
your data. VibeDB has no release support window. Fixes land on `main`.
Check [compatibility](docs/status.md) before changing builds.

## Supported versions and reporting

1. Request a private reporting channel in a public issue. Omit the
   vulnerability details, credentials and reproducer.
2. Wait for a private channel. Include the commit, Go version, operating
   system, filesystem, impact and a minimal example there.
3. Remove credentials, customer records and private keys from attachments.
   A development cluster directory contains secrets.

## Trust boundaries

- **Embedded (`vibedb`, `query`, `sql/driver`):** Opens no sockets. The host
  application owns network exposure, auth, permissions, and backups. Writer
  locks coordinate cooperating VibeDB processes only—keep files, journals,
  `txn.vtm`, and directories in one trusted boundary.
- **Distributed services:** Require mTLS 1.3 with binary NodeIDs in a critical
  X.509 extension (DNS/CN ignored), per-class ALPN separation, and explicit
  capability policies ([security model](docs/design/security.md)).
- **Development plaintext & `pgwire`:** `-dev-plaintext-loopback`,
  `-pg-dev-listen`, and `pgwire.Trust()` are unauthenticated loopback
  conveniences—never expose them via proxies or port forwards. The gateway
  refuses a non-loopback PostgreSQL listener without `PGTLSConfig` + `PGUsers`
  (SCRAM-SHA-256). An embedded `pgwire.Server` does not check its listen
  address: pair `RequireTLS: true` with `pgwire.SCRAM(...)` on any
  non-loopback listener.
- **TLS rotation:** Rotating credentials revokes old-generation streams, which
  can leave an in-flight write outcome unknown—always retry with the exact
  retained request identity and bytes.
- **Secrets to protect:** TLS private keys/roots, `authorization-policy.vibejson`,
  `wal-key-source`, `durable-ack-key`, route seeds, session journals, backup
  repositories, and temporary Kind bootstrap directories.

## Source map

- [internal/servicetls/](internal/servicetls/) · [internal/serviceauthz/](internal/serviceauthz/) · [internal/rafttransport/identity.go](internal/rafttransport/identity.go)
- [pgwire/server.go](pgwire/server.go) · [pgwire/scram.go](pgwire/scram.go)
