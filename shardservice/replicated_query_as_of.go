package shardservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type replicatedSQLAsOfReadSource interface {
	NewAsOfReadSession(
		context.Context,
		*replicatedstate.AsOfReadCut,
		query.ExecOptions,
	) (*sqldriver.ReplicatedReadSession, error)
}

func executeFencedSQLBudgetAsOf(
	ctx context.Context,
	source replicatedSQLAsOfReadSource,
	cut *replicatedstate.AsOfReadCut,
	req *ShardRequest,
	budget replicatedSQLBudget,
	frame *replicatedSQLLease,
	semanticDirect bool,
) (res fencedSQLResult, err error) {
	defer res.checkContext(ctx, &err)
	if !validFencedSQLRead(req, false) {
		return fencedSQLReply(NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode"),
			budget.resultBytes, semanticDirect)
	}
	flag := &frame.cancel
	flag.Reset()
	flag.BindDone(ctx.Done())
	defer flag.BindDone(nil)
	options := budget.execOptions(req, flag)
	options.Memory = beginReplicatedSQLMemory(&frame.memory, flag)
	defer func() { err = endReplicatedSQLMemory(&frame.memory, flag, err) }()

	session, err := source.NewAsOfReadSession(ctx, cut, options)
	if err != nil {
		return fencedSQLResult{}, err
	}
	return executeFencedSQLSession(ctx, session, req, budget, frame, semanticDirect)
}
