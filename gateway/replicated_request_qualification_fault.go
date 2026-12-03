package gateway

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// qualificationAbandonDecisionEnvironment names a directory that arms one
// process-qualification fault (internal/gatewayruntime
// prepared_write_ddl_dev_process_test.go). Unset, it costs one cached lookup
// per decision of a request with two or more targets.
//
// The first such request whose every target prepared claims the directory's
// "arm" file by renaming it to "parked" (one claim across every process that
// shares the directory), holds its execution pin while "parked" exists, and
// then returns without proposing its decision. Its drive ends exactly as a
// coordinator that died after its prepares would: the pin hold ends, and only
// recovery can settle the request.
const qualificationAbandonDecisionEnvironment = "VIBEDB_QUALIFICATION_ABANDON_DECISION"

var errDurableRequestQualificationAbandoned = errors.New(
	"gateway: qualification fault abandoned the request before its decision")

var qualificationAbandonDecisionDirectory = sync.OnceValue(func() string {
	return os.Getenv(qualificationAbandonDecisionEnvironment)
})

func qualificationAbandonDecision() bool {
	directory := qualificationAbandonDecisionDirectory()
	if directory == "" {
		return false
	}
	parked := filepath.Join(directory, "parked")
	if os.Rename(filepath.Join(directory, "arm"), parked) != nil {
		return false
	}
	// The wait outlives the caller's deadline on purpose: the pin stays held
	// until the qualification releases the request, not until its client
	// gives up.
	for {
		if _, err := os.Stat(parked); errors.Is(err, fs.ErrNotExist) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
}
