// Package sql parses VibeDB statements and resolves references to columns
// and output expressions. It works without opening a database.
//
// Use [ParseStatement] for a single statement or [Parse] for a SELECT.
// For repeated work, reuse a [Parser] and call [Parser.ParseStatement].
// Its next parse invalidates the previous result, including the strings,
// slices and nodes reachable from it. Positions are UTF-8 byte offsets.
//
// The parser checks limits on nesting, expressions, parameters and working
// memory. Use [Parser.SetCancellationCheck] to stop a long parse. For
// catalog-aware name resolution, see [Parser.ParseStatementWithCatalog].
//
// # Resolving names
//
// An ORDER BY position starts at one. A matching output alias can refer
// to a selected path or to a computed result. Duplicate matches are ambiguous.
// A qualified name always refers to an input. An absent JSON field and an
// explicit null remain distinguishable for predicates such as IS MISSING.
//
// # Executing a statement
//
// Parsing establishes syntax. The execution backend checks the schema,
// supported operations and resource limits. Use the root vibedb package
// to execute SQL in a session. Use the query package for a prepared plan
// over a segment or snapshot. See docs/reference/sql.md for examples.
package sql
