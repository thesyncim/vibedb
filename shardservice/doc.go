// Package shardservice handles requests from a VibeDB gateway.
//
// Use [Server] for a static shard with one owner. Use [ReplicatedServer]
// for reads and proposals against replicated state. Each endpoint has its
// own message format, admission checks and retry rules. Match the gateway
// to the endpoint before sending requests.
//
// The serving layer supplies TLS identity and capability checks. Raw
// handlers also exist for local tests. See docs/reference/protocols.md
// before exposing a listener.
package shardservice
