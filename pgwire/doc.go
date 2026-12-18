// Package pgwire accepts PostgreSQL v3 clients on a VibeDB SQL backend.
// Each connection owns a session with its own prepared statements, portals
// and transaction state.
//
// # Connect securely
//
// On a network listener, configure Options.TLSConfig, require TLS and use
// SCRAM-SHA-256. Clients negotiate TLS with SSLRequest. Direct TLS and
// SCRAM-SHA-256-PLUS are unsupported. Reserve plaintext and trust
// authentication for a trusted local boundary.
//
// # Run a query
//
// Clients can send a simple query or use the extended Parse, Bind, Describe,
// Execute and Sync messages. Check result metadata for each expression.
// A JSON value can have a different wire type from a declared SQL column.
// Protocol NULL has no payload and differs from the JSON text "null".
//
// The adapter exposes selected catalog views, COPY, notifications and
// cancellation. Scope and limits depend on the backend. Test schema discovery,
// binary formats and transaction handling with your client. See
// docs/api/pgwire.md for connection examples, job control and SQLSTATEs.
package pgwire
