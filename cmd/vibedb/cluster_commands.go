//go:build !norepl

package main

import (
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
)

func runClusterSubcommand(subcommand string, args []string) int {
	switch subcommand {
	case "promote":
		return runPromotion(args)
	case "dev":
		return runClusterDev(args)
	case "init-operator":
		return runClusterInitOperator(args)
	case "init-node":
		return runClusterInitNode(args)
	case "rotate-cert":
		return runClusterRotateCert(args)
	case "policy":
		return runClusterPolicy(args)
	case "version":
		return runClusterVersion(args)
	case "upgrade":
		return runClusterUpgrade(args)
	case "pitr":
		return runClusterPITR(args)
	case "backup":
		return runClusterBackup(args)
	case "doctor":
		return runClusterDoctor(args)
	case "nodes", "join", "rebalance", "decommission", "status":
		return runClusterControl("cluster_"+subcommand, args)
	default:
		return usageError(os.Stderr, "cluster", "unknown cluster subcommand %q", subcommand)
	}
}

// lookupCommandUsage returns the detailed usage printer for commands whose
// usage is richer than their one-line synopsis in usageLines.
func lookupCommandUsage(command string) func(io.Writer) {
	switch command {
	case "cluster backup":
		return clusterBackupUsage
	case "cluster doctor":
		return clusterDoctorUsage
	case "cluster pitr":
		return clusterPITRUsage
	case "cluster policy":
		return clusterPolicyUsage
	case "cluster upgrade":
		return clusterUpgradeUsage
	case clusterControlCommand(clustercontrol.OpNodes):
		return func(w io.Writer) { clusterControlUsage(w, clustercontrol.OpNodes) }
	case clusterControlCommand(clustercontrol.OpJoin):
		return func(w io.Writer) { clusterControlUsage(w, clustercontrol.OpJoin) }
	case clusterControlCommand(clustercontrol.OpRebalance):
		return func(w io.Writer) { clusterControlUsage(w, clustercontrol.OpRebalance) }
	case clusterControlCommand(clustercontrol.OpDecommission):
		return func(w io.Writer) { clusterControlUsage(w, clustercontrol.OpDecommission) }
	case clusterControlCommand(clustercontrol.OpStatus):
		return func(w io.Writer) { clusterControlUsage(w, clustercontrol.OpStatus) }
	default:
		return nil
	}
}
