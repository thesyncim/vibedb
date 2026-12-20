package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/shardservice"
)

// The memory qualification runs the gateway in three child processes. Their
// stderr tails can roll over during shutdown. Append bounded evidence to the
// fixture's existing file only on a lost page. Never log SQL, keys, cursor
// handles or error text supplied by a peer.
var cursorLossSamples atomic.Uint64

func recordCursorLoss(stage string, pin *sqlCursorPin, response *shardservice.ReplicatedResponse, err error) {
	path := os.Getenv("VIBEDB_QUALIFICATION_CURSOR_DIAGNOSTICS")
	if path == "" || cursorLossSamples.Add(1) > 16 {
		return
	}
	file, openErr := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if openErr != nil {
		return
	}
	defer file.Close()
	var member, term uint64
	if pin != nil {
		member, term = pin.member, pin.fence.Term
	}
	var kind shardservice.ReplicatedResponseKind
	var refusal shardservice.ReplicatedRefusalCode
	var replyTerm uint64
	if response != nil {
		kind, refusal, replyTerm = response.Kind, response.Refusal, response.State.Fence.Term
	}
	cause := "none"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		cause = "deadline"
	case errors.Is(err, context.Canceled):
		cause = "cancel"
	case errors.Is(err, shardservice.ErrReplicatedWire):
		cause = "wire"
	case errors.Is(err, ErrReplicatedRoute):
		cause = "route"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		cause = "eof"
	case err != nil:
		cause = "other"
	}
	fmt.Fprintf(file, "pid=%d stage=%s member=%d term=%d reply_term=%d kind=%d refusal=%d cause=%s type=%T\n",
		os.Getpid(), stage, member, term, replyTerm, kind, refusal, cause, err)
}
