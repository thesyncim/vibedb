// Command vibedb provides operator-facing workflows composed from the shipped
// gateway and shard commands.
package main

import (
	"fmt"
	"os"
)

func main() { os.Exit(run(os.Args)) }

func run(args []string) int {
	if len(args) >= 2 && args[1] == "snapshot" {
		return runSnapshot(args[2:])
	}
	if len(args) >= 2 && args[1] == "import" {
		return runImport(args[2:])
	}
	if len(args) < 3 || args[1] != "cluster" {
		usage()
		return 2
	}
	switch args[2] {
	case "promote":
		return runPromotion(args[3:])
	case "dev":
		return runClusterDev(args[3:])
	case "init-operator":
		return runClusterInitOperator(args[3:])
	case "init-node":
		return runClusterInitNode(args[3:])
	case "rotate-cert":
		return runClusterRotateCert(args[3:])
	case "policy":
		return runClusterPolicy(args[3:])
	case "version":
		return runClusterVersion(args[3:])
	case "upgrade":
		return runClusterUpgrade(args[3:])
	case "pitr":
		return runClusterPITR(args[3:])
	case "backup":
		return runClusterBackup(args[3:])
	case "doctor":
		return runClusterDoctor(args[3:])
	case "nodes", "join", "rebalance", "decommission", "status":
		return runClusterControl("cluster_"+args[2], args[3:])
	default:
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  vibedb snapshot --root DIR (--db FILE | --from HTTPS_URL) [--every INTERVAL]")
	fmt.Fprintln(os.Stderr, "  vibedb snapshot --root DIR (--listen ADDR --cert FILE --key FILE | --restore NEW_DIR [--version ID])")
	fmt.Fprintln(os.Stderr, "  vibedb cluster promote --root DIR [--db FILE --table-schema FILE ... | --status | --cancel | --standby]")
	fmt.Fprintln(os.Stderr, "  vibedb import (--db <path> | --dsn <postgres://...>) [--file <dump.sql | ->] [--batch-size 2000] [--batch-bytes 4194304] [--skip-unsupported] [--progress] [--json] [dump.sql | -]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster dev --replicas 1|3 [--physical-nodes 3|6] [--pg-listen address | --pg-listens address,...] [--metrics-http-listens address,...] [--node-max-memory-bytes N] [--table-schema file ...] --root <absolute-path>")
	fmt.Fprintln(os.Stderr, "  vibedb cluster init-operator --ca-cert <pem> --ca-key <pem> (--trust-domain-from <cert.pem> | --cluster-id <hex> --cluster-incarnation <hex>) --address <host:port> --server-node <hex> --out-dir <abs-path> [--roots <pem>] [--policy <path> --update-policy]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster init-node --ca-cert <pem> --ca-key <pem> (--trust-domain-from <cert.pem> | --cluster-id <hex> --cluster-incarnation <hex>) --root <abs-path> --out-dir <abs-path> --policy <abs-path> --failure-domain <name> --peer <host:port> --native <host:port> --snapshot <host:port> --control <host:port> --grant-node <hex>[,<hex>...]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster rotate-cert --ca-cert <pem> --ca-key <pem> --cert <pem> --key <pem> [--reuse-key] [--valid-for 8760h] [--node-descriptor <path>]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster policy (show|grant|revoke) --policy <path> [--node-id <hex>] [--capabilities <csv> | --all]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster version [--json] [--check-peers <v1,v2,...>] [--endpoints <url1,url2,...>] [--active <v>]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster upgrade (status|plan|prepare|advance|finalize|abort) --endpoints <url1,url2,...> [--target <v>] [--json]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster nodes --profile <auth-client.vibejson> [--json] [--wait duration]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster join --profile <auth-client.vibejson> --node-file <public-node.vibejson> [--json] [--request-id hex] [--wait duration]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster rebalance --profile <auth-client.vibejson> [--json] [--request-id hex] [--wait duration]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster decommission --profile <auth-client.vibejson> --node <node-id> --incarnation <n> [--json] [--request-id hex] [--wait duration]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster status --profile <auth-client.vibejson> --operation <operation-id> [--json] [--wait duration]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster pitr (status|prune|export) --archive <path|s3://...> [...]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster backup [create|list|status|release] --profile <auth-client.vibejson> [--backup-id <hex>] [--snapshot-timestamp <ns> [--snapshot-logical <n>] | --allow-partial-transactions] [--json]")
	fmt.Fprintln(os.Stderr, "  vibedb cluster doctor [--gateways <url,...>] [--shards <url,...>] [--endpoints <url,...>] [--cluster-root <dir>] [--ca-cert <pem>] [--cert <pem> --key <pem>] [--timeout 5s] [--json]")
}
