//go:build !norepl

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
)

const (
	clusterControlDefaultWait = 30 * time.Second
	clusterControlGrace       = 15 * time.Second
)

// runClusterControl is the shipped operator path.  It deliberately builds a
// clustercontrol.Request and sends it through the authenticated gateway-client
// listener; no command-local or test-only transport is available.
func runClusterControl(operation string, arguments []string) int {
	cmd := clusterControlCommand(operation)
	flags := flag.NewFlagSet(cmd, flag.ContinueOnError)
	var options struct {
		profile, nodeFile, nodeID, operationID, requestID string
		json                                              bool
		wait                                              time.Duration
		incarnation                                       uint64
		desiredNodeCount                                  uint
		maxMoves                                          uint
		maxMigrationBytes                                 uint64
		hysteresisPPM                                     uint64
	}
	flags.StringVar(&options.profile, "profile", "", "canonical authenticated operator client profile")
	flags.StringVar(&options.requestID, "request-id", "", "lowercase 256-bit idempotency request ID (generated when omitted)")
	flags.BoolVar(&options.json, "json", false, "emit the canonical machine-readable response")
	flags.DurationVar(&options.wait, "wait", 0, "server progress wait duration; cancellation never cancels the durable operation")
	flags.StringVar(&options.nodeFile, "node-file", "", "canonical public empty-node descriptor for join")
	flags.StringVar(&options.nodeID, "node", "", "retiring physical node ID for decommission")
	flags.StringVar(&options.operationID, "operation", "", "durable operation ID for status")
	flags.Uint64Var(&options.incarnation, "incarnation", 0, "retiring node incarnation for decommission")
	flags.UintVar(&options.desiredNodeCount, "desired-node-count", 0, "desired physical-node count for rebalance")
	flags.UintVar(&options.maxMoves, "max-moves", 0, "maximum moves admitted in one rebalance intent")
	flags.Uint64Var(&options.maxMigrationBytes, "max-migration-bytes", 0, "maximum migration bytes admitted in one rebalance intent")
	flags.Uint64Var(&options.hysteresisPPM, "hysteresis-ppm", 0, "minimum placement improvement in parts per million")
	if !parseCommandFlags(os.Stderr, flags, cmd, arguments) {
		return 2
	}
	switch {
	case options.profile == "":
		return usageError(os.Stderr, cmd, "--profile is required")
	case options.wait < 0:
		return usageError(os.Stderr, cmd, "--wait must not be negative")
	case operation == clustercontrol.OpJoin && options.nodeFile == "":
		return usageError(os.Stderr, cmd, "--node-file is required")
	case operation == clustercontrol.OpDecommission && (options.nodeID == "" || options.incarnation == 0):
		return usageError(os.Stderr, cmd, "--node and --incarnation are required")
	case operation == clustercontrol.OpStatus && options.operationID == "":
		return usageError(os.Stderr, cmd, "--operation is required")
	case operation != clustercontrol.OpJoin && options.nodeFile != "":
		return usageError(os.Stderr, cmd, "--node-file applies only to cluster join")
	case operation != clustercontrol.OpDecommission && (options.nodeID != "" || options.incarnation != 0):
		return usageError(os.Stderr, cmd, "--node and --incarnation apply only to cluster decommission")
	case operation != clustercontrol.OpStatus && options.operationID != "":
		return usageError(os.Stderr, cmd, "--operation applies only to cluster status")
	}

	requestID := options.requestID
	if requestID == "" {
		var err error
		requestID, err = clustercontrol.NewRequestID()
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: generate request ID: %v\n", cmd, err)
			return 1
		}
	}
	profile, err := clustercontrol.LoadProfile(options.profile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: load profile: %v\n", cmd, err)
		return 1
	}
	client, err := clustercontrol.NewClient(profile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: create authenticated client: %v\n", cmd, err)
		return 1
	}
	defer client.Close()

	request := clustercontrol.Request{Format: clustercontrol.Format, Op: operation, RequestID: requestID}
	if options.wait > 0 {
		if options.wait > time.Duration(clustercontrol.MaxWaitMillis)*time.Millisecond {
			return usageError(os.Stderr, cmd, "--wait exceeds the 24-hour bound")
		}
		request.WaitMillis = uint64(options.wait / time.Millisecond)
	}
	switch operation {
	case clustercontrol.OpJoin:
		descriptor, descriptorErr := clustercontrol.LoadNodeDescriptor(options.nodeFile)
		if descriptorErr != nil {
			fmt.Fprintf(os.Stderr, "cluster join: load node descriptor: %v\n", descriptorErr)
			return 1
		}
		request.NodeDescriptor = &descriptor
	case clustercontrol.OpRebalance:
		if options.maxMoves == 0 {
			options.maxMoves = 4096
		}
		if options.maxMigrationBytes == 0 {
			options.maxMigrationBytes = 1 << 30
		}
		if options.maxMoves > 4096 || options.desiredNodeCount > 4096 {
			return usageError(os.Stderr, cmd, "--max-moves and --desired-node-count must not exceed 4096")
		}
		request.MaxMoves = uint16(options.maxMoves)
		request.MaxMigrationBytes = options.maxMigrationBytes
		request.DesiredNodeCount = uint16(options.desiredNodeCount)
		request.HysteresisPPM = options.hysteresisPPM
	case clustercontrol.OpDecommission:
		request.NodeID = options.nodeID
		request.NodeIncarnation = options.incarnation
	case clustercontrol.OpStatus:
		request.OperationID = options.operationID
	}

	waitFor := clusterControlDefaultWait
	if options.wait > 0 {
		waitFor = options.wait + clusterControlGrace
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	response, executeErr := client.Execute(ctx, request)
	if response.RequestID != "" {
		if printErr := printClusterResponse(response, options.json); printErr != nil {
			fmt.Fprintf(os.Stderr, "%s: print response: %v\n", cmd, printErr)
			return 1
		}
	}
	if executeErr != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", cmd, executeErr)
		return 1
	}
	return 0
}

func printClusterResponse(response clustercontrol.Response, asJSON bool) error {
	return writeClusterResponse(os.Stdout, response, asJSON)
}

func writeClusterResponse(out io.Writer, response clustercontrol.Response, asJSON bool) error {
	if asJSON {
		raw, err := clustercontrol.EncodeResponse(response)
		if err != nil {
			return err
		}
		_, err = out.Write(raw)
		return err
	}
	fmt.Fprintf(out, "op=%s ok=%t request_id=%s", response.Op, response.OK, response.RequestID)
	if response.OperationID != "" {
		fmt.Fprintf(out, " operation_id=%s", response.OperationID)
	}
	if response.State != "" {
		fmt.Fprintf(out, " state=%s", response.State)
	}
	fmt.Fprintf(out, " catalog_generation=%d directory_revision=%d safe_to_stop=%t\n",
		response.CatalogGeneration, response.DirectoryRevision, response.SafeToStop)
	for _, node := range response.Nodes {
		fmt.Fprintf(out, "node=%s incarnation=%d lifecycle=%s revision=%d catalog_generation=%d safe_to_stop=%t",
			node.NodeID, node.Incarnation, node.Lifecycle, node.Revision, node.CatalogGeneration, node.SafeToStop)
		if node.ThrottledCalls != 0 || node.ThrottledBytes != 0 {
			fmt.Fprintf(out, " throttled_calls=%d throttled_bytes=%d", node.ThrottledCalls, node.ThrottledBytes)
		}
		fmt.Fprintln(out)
	}
	for _, blocker := range response.Blockers {
		fmt.Fprintf(out, "blocker=%s detail=%s", blocker.Code, blocker.Detail)
		if blocker.NodeID != "" {
			fmt.Fprintf(out, " node=%s incarnation=%d revision=%d", blocker.NodeID, blocker.NodeIncarnation, blocker.Revision)
		}
		fmt.Fprintln(out)
	}
	for _, advisory := range response.Advisories {
		fmt.Fprintf(out, "advisory=%s", advisory.Code)
		if advisory.Replicas != 0 {
			fmt.Fprintf(out, " replicas=%d", advisory.Replicas)
		}
		fmt.Fprintf(out, " detail=%s\n", advisory.Detail)
	}
	for _, enrollment := range response.Enrollments {
		fmt.Fprintf(out, "enrollment group=%s ordinal=%d state=%s target=%s",
			enrollment.Group, enrollment.ReplicaOrdinal, enrollment.State, enrollment.TargetNodeID)
		if enrollment.MoveOperationID != "" {
			fmt.Fprintf(out, " move_operation_id=%s", enrollment.MoveOperationID)
		}
		fmt.Fprintln(out)
	}
	if response.Error != "" {
		fmt.Fprintf(out, "error=%s\n", response.Error)
	}
	return nil
}

// clusterControlCommand names the CLI command of a clustercontrol operation:
// "cluster_join" is run as "vibedb cluster join".
func clusterControlCommand(operation string) string {
	return "cluster " + strings.TrimPrefix(operation, "cluster_")
}

func clusterControlUsage(w io.Writer, operation string) {
	fmt.Fprintf(w, "usage: vibedb %s --profile <auth-client.vibejson> [--json] [--request-id <hex>] [--wait <duration>]", clusterControlCommand(operation))
	switch operation {
	case clustercontrol.OpJoin:
		fmt.Fprint(w, " --node-file <public-node.vibejson>")
	case clustercontrol.OpDecommission:
		fmt.Fprint(w, " --node <node-id> --incarnation <n>")
	case clustercontrol.OpStatus:
		fmt.Fprint(w, " --operation <operation-id>")
	case clustercontrol.OpRebalance:
		fmt.Fprint(w, " [--max-moves <n>] [--max-migration-bytes <n>] [--desired-node-count <n>] [--hysteresis-ppm <n>]")
	}
	fmt.Fprintln(w)
}
