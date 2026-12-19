# Reference

[Documentation](../README.md) · [Compatibility](../status.md)

Use the reference that matches your build. Check the [compatibility limits](../status.md) before upgrading.

## Applications

- [SQL dialect](sql.md) covers statements, types and parameter binding.
- [Procedures](procedures.md) and [triggers](triggers.md) list PL/pgSQL limits and working examples.
- [Match clients to listeners](protocols.md). For a Go session
  over a socket, see the [native wire format](native-wire.md).
- [Defaults and limits](limits.md) distinguish spill thresholds from hard limits.

## Operations

- [Command line](cli.md) lists the tools for starting a cluster, importing
  data, inspecting health and restoring a backup.
- [Import measurements](import-measurements.md) record when `import --bulk`
  saved work on three dumps and when it cost more, with the commands to
  time your own.
- [On-disk format](../format.md) describes the files that make up a
  database and how to interpret them.

## What the tests cover

Look up [embedded write guarantees](../capabilities.md) or inspect the
[cluster tests by feature](../distributed-feature-state.md). Check the
deployment mode before relying on a result.
