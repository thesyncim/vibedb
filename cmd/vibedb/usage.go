package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
)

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

// errUsageReported tells a caller that a usage error was already printed.
var errUsageReported = errors.New("usage error reported")

// usageError is the one way a vibedb command reports a command-line mistake:
// a line naming the command and what is wrong, then that command's usage, all
// on w (stderr). It returns exit status 2. command is the subcommand path
// without the program name, such as "cluster promote", and prefixes the
// reason as every command's runtime errors are prefixed; "" means vibedb
// itself.
func usageError(w io.Writer, command, format string, args ...any) int {
	name := command
	if name == "" {
		name = "vibedb"
	}
	fmt.Fprintf(w, "%s: %s\n", name, fmt.Sprintf(format, args...))
	commandUsage(w, command)
	return 2
}

// commandUsage prints the usage of command, or of every command when no
// synopsis matches it.
func commandUsage(w io.Writer, command string) {
	for prefix := command; prefix != ""; {
		if print := lookupCommandUsage(prefix); print != nil {
			print(w)
			return
		}
		i := strings.LastIndexByte(prefix, ' ')
		if i < 0 {
			break
		}
		prefix = prefix[:i]
	}
	printUsageLines(w, command)
}

// printUsageLines prints the synopses of command and its subcommands, or all
// synopses when command is "" or matches none.
func printUsageLines(w io.Writer, command string) {
	want := "vibedb " + command
	matched := 0
	for _, line := range usageLines {
		if command != "" && (line == want || strings.HasPrefix(line, want+" ")) {
			matched++
		}
	}
	fmt.Fprintln(w, "usage:")
	for _, line := range usageLines {
		if matched == 0 || line == want || strings.HasPrefix(line, want+" ") {
			fmt.Fprintln(w, "  "+line)
		}
	}
}

// parseCommandFlags parses args with fs. The flag package reports a parse
// failure itself (the reason, then every flag with its default, or just the
// flags for -h); a stray positional argument is reported through usageError.
// It returns false when either was reported; the caller then exits with
// status 2.
func parseCommandFlags(w io.Writer, fs *flag.FlagSet, command string, args []string) bool {
	fs.SetOutput(w)
	if err := fs.Parse(args); err != nil {
		return false
	}
	if fs.NArg() != 0 {
		usageError(w, command, "unexpected argument %q", fs.Arg(0))
		return false
	}
	return true
}

// missingFlags lists, as "--a, --b", the named flags of fs whose value is
// still empty; "" when every one is set.
func missingFlags(fs *flag.FlagSet, names ...string) string {
	var missing []string
	for _, name := range names {
		if f := fs.Lookup(name); f != nil && f.Value.String() == "" {
			missing = append(missing, "--"+name)
		}
	}
	return strings.Join(missing, ", ")
}
