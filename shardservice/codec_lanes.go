package shardservice

import (
	"math"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/exchange"
)

func encodeRepartitionRequest(e *encbuf, request RepartitionRequest) {
	e.fixed16(request.Operation)
	e.u32(request.Stage)
	e.u32(request.Attempt)
	e.u32(uint32(request.Producer))
	e.u32(uint32(len(request.KeyColumns)))
	for _, column := range request.KeyColumns {
		e.u32(uint32(column))
	}
	e.u32(uint32(len(request.Targets)))
	for i := range request.Targets {
		target := request.Targets[i]
		e.bytes(target.Address)
		e.str(string(target.Distribution))
		e.str(string(target.Shard))
		e.u64(uint64(target.AllocationGeneration))
		e.u64(uint64(target.RoutingVersion))
		e.u64(uint64(target.OwnershipEpoch))
	}
	e.u32(request.BlockRows)
	e.u32(request.BlockBytes)
	e.u64(request.MaxMemory)
}

func decodeRepartitionRequest(d *deccur) (RepartitionRequest, error) {
	request := RepartitionRequest{
		Operation: exchange.ID(d.fixed16()), Stage: d.u32(), Attempt: d.u32(),
	}
	producer := d.u32()
	if producer > math.MaxUint16 {
		return RepartitionRequest{}, errBadRepartition
	}
	request.Producer = uint16(producer)
	keys := d.count(4, MaxRepartitionKeyColumns)
	if keys != 0 {
		request.KeyColumns = make([]uint16, keys)
		for i := range request.KeyColumns {
			column := d.u32()
			if column > math.MaxUint16 {
				return RepartitionRequest{}, errBadRepartition
			}
			request.KeyColumns[i] = uint16(column)
		}
	}
	targets := d.count(36, MaxRepartitionTargets)
	if targets != 0 {
		request.Targets = make([]RepartitionTarget, targets)
		for i := range request.Targets {
			request.Targets[i] = RepartitionTarget{
				Address: d.slice(), Distribution: distribution.DistributionName(d.str()),
				Shard:                distribution.ShardID(d.str()),
				AllocationGeneration: distribution.ShardAllocationGeneration(d.u64()),
				RoutingVersion:       distribution.RoutingVersion(d.u64()),
				OwnershipEpoch:       distribution.OwnershipEpoch(d.u64()),
			}
		}
	}
	request.BlockRows = d.u32()
	request.BlockBytes = d.u32()
	request.MaxMemory = d.u64()
	if d.bad() {
		return RepartitionRequest{}, d.why
	}
	if !request.canonical() {
		return RepartitionRequest{}, errBadRepartition
	}
	return request, nil
}

func encodeExchangeRequest(e *encbuf, request ExchangeRequest) {
	e.u8(uint8(request.Operation))
	e.fixed16(request.Key.Operation)
	e.u32(request.Key.Stage)
	e.u32(request.Key.Partition)
	e.u32(request.Key.Attempt)
	switch request.Operation {
	case ExchangeOpen:
		e.u32(uint32(request.Producers))
		e.u32(uint32(request.QueuedBatches))
		e.u32(uint32(request.ProducerBatches))
		e.u64(request.BufferedRows)
		e.u64(request.BufferedBytes)
		e.u64(request.TotalRows)
		e.u64(request.TotalBytes)
	case ExchangePush:
		encodeExchangeBatch(e, request.Batch)
	case ExchangePull:
		if request.HasAck {
			e.u8(1)
			e.u32(uint32(request.AckProducer))
			e.u32(request.AckSequence)
		} else {
			e.u8(0)
		}
	case ExchangeReduce:
		e.fixed16(request.Output.Operation)
		e.u32(request.Output.Stage)
		e.u32(request.Output.Partition)
		e.u32(request.Output.Attempt)
		e.u32(uint32(len(request.Kinds)))
		for _, kind := range request.Kinds {
			e.u8(uint8(kind))
		}
		e.u32(uint32(len(request.GroupKeys)))
		for _, column := range request.GroupKeys {
			e.u32(uint32(column))
		}
		e.u64(request.MaxStateBytes)
		e.u32(request.BlockRows)
		e.u32(request.BlockBytes)
	}
}

func decodeExchangeRequest(d *deccur) (ExchangeRequest, error) {
	request := ExchangeRequest{
		Operation: ExchangeOperation(d.u8()),
		Key: exchange.Key{
			Operation: exchange.ID(d.fixed16()),
			Stage:     d.u32(), Partition: d.u32(), Attempt: d.u32(),
		},
	}
	switch request.Operation {
	case ExchangeOpen:
		producers := d.u32()
		queued := d.u32()
		producerBatches := d.u32()
		if producers > math.MaxUint16 || queued > math.MaxUint16 || producerBatches > math.MaxUint16 {
			return ExchangeRequest{}, errBadExchange
		}
		request.Producers = uint16(producers)
		request.QueuedBatches = uint16(queued)
		request.ProducerBatches = uint16(producerBatches)
		request.BufferedRows = d.u64()
		request.BufferedBytes = d.u64()
		request.TotalRows = d.u64()
		request.TotalBytes = d.u64()
	case ExchangePush:
		batch, err := decodeExchangeBatch(d)
		if err != nil {
			return ExchangeRequest{}, err
		}
		request.Batch = batch
	case ExchangePull:
		present := d.u8()
		if present > 1 {
			return ExchangeRequest{}, errBadPresence
		}
		request.HasAck = present == 1
		if request.HasAck {
			producer := d.u32()
			if producer > math.MaxUint16 {
				return ExchangeRequest{}, errBadExchange
			}
			request.AckProducer = uint16(producer)
			request.AckSequence = d.u32()
		}
	case ExchangeCancel:
	case ExchangeReduce:
		request.Output = exchange.Key{
			Operation: exchange.ID(d.fixed16()), Stage: d.u32(),
			Partition: d.u32(), Attempt: d.u32(),
		}
		kinds := d.count(1, MaxExchangeReducerColumns)
		if kinds > 0 {
			request.Kinds = make([]distributedagg.Kind, kinds)
			for i := range request.Kinds {
				request.Kinds[i] = distributedagg.Kind(d.u8())
			}
		}
		keys := d.count(4, MaxRepartitionKeyColumns)
		if keys > 0 {
			request.GroupKeys = make([]uint16, keys)
			for i := range request.GroupKeys {
				column := d.u32()
				if column > math.MaxUint16 {
					return ExchangeRequest{}, errBadExchange
				}
				request.GroupKeys[i] = uint16(column)
			}
		}
		request.MaxStateBytes = d.u64()
		request.BlockRows = d.u32()
		request.BlockBytes = d.u32()
	default:
		return ExchangeRequest{}, errBadEnum
	}
	if d.bad() {
		return ExchangeRequest{}, d.why
	}
	if !request.canonical() {
		return ExchangeRequest{}, errBadExchange
	}
	return request, nil
}

func encodeExchangeBatch(e *encbuf, batch exchange.Batch) {
	e.u32(uint32(batch.Producer))
	e.u32(batch.Sequence)
	e.u32(batch.Rows)
	if batch.Final {
		e.u8(1)
	} else {
		e.u8(0)
	}
	e.bytes(batch.Data)
}

func decodeExchangeBatch(d *deccur) (exchange.Batch, error) {
	producer := d.u32()
	batch := exchange.Batch{Sequence: d.u32(), Rows: d.u32()}
	final := d.u8()
	if producer > math.MaxUint16 || final > 1 {
		return exchange.Batch{}, errBadExchange
	}
	batch.Producer = uint16(producer)
	batch.Final = final == 1
	batch.Data = d.slice()
	if d.bad() {
		return exchange.Batch{}, d.why
	}
	if !canonicalExchangeBatch(batch) {
		return exchange.Batch{}, errBadExchange
	}
	return batch, nil
}

func encodeExchangeReply(e *encbuf, reply ExchangeReply) {
	e.u8(uint8(reply.Operation))
	if reply.Operation != ExchangePull {
		return
	}
	if reply.EOF {
		e.u8(1)
		return
	}
	e.u8(0)
	encodeExchangeBatch(e, reply.Batch)
}

func decodeExchangeReply(d *deccur) (ExchangeReply, error) {
	reply := ExchangeReply{Operation: ExchangeOperation(d.u8())}
	if !reply.Operation.valid() {
		return ExchangeReply{}, errBadEnum
	}
	if reply.Operation == ExchangePull {
		eof := d.u8()
		if eof > 1 {
			return ExchangeReply{}, errBadPresence
		}
		reply.EOF = eof == 1
		if !reply.EOF {
			batch, err := decodeExchangeBatch(d)
			if err != nil {
				return ExchangeReply{}, err
			}
			reply.Batch = batch
		}
	}
	if d.bad() {
		return ExchangeReply{}, d.why
	}
	if !reply.canonical() {
		return ExchangeReply{}, errBadExchange
	}
	return reply, nil
}

func encodeTransactionRequest(e *encbuf, tx TransactionRequest) {
	e.u8(uint8(tx.Operation))
	if tx.Operation.stages() {
		e.bytes(tx.Record)
		return
	}
	if tx.Operation.stagesManifestCoordinator() {
		e.bytes(tx.Record)
		e.bytes(tx.ManifestSegment)
		return
	}
	if tx.Operation.stagesManifestSegment() {
		e.fixed16(tx.ID)
		e.bytes(tx.ManifestSegment)
		return
	}
	if tx.Operation.readsManifestSegment() {
		e.fixed16(tx.ID)
		e.u32(tx.SegmentIndex)
		return
	}
	e.fixed16(tx.ID)
	e.u64(tx.Revision)
}

func decodeTransactionRequest(d *deccur) (TransactionRequest, error) {
	tx := TransactionRequest{Operation: TransactionOperation(d.u8())}
	if d.bad() {
		return TransactionRequest{}, d.why
	}
	if tx.Operation == TransactionNone {
		return TransactionRequest{}, errBadTransaction
	}
	if tx.Operation.stages() {
		tx.Record = d.slice()
	} else if tx.Operation.stagesManifestCoordinator() {
		tx.Record = d.slice()
		tx.ManifestSegment = d.slice()
	} else if tx.Operation.stagesManifestSegment() {
		tx.ID = distributedtxn.ID(d.fixed16())
		tx.ManifestSegment = d.slice()
	} else if tx.Operation.readsManifestSegment() {
		tx.ID = distributedtxn.ID(d.fixed16())
		tx.SegmentIndex = d.u32()
	} else {
		tx.ID = distributedtxn.ID(d.fixed16())
		tx.Revision = d.u64()
	}
	if d.bad() {
		return TransactionRequest{}, d.why
	}
	if err := validateTransactionRequest(&tx, true); err != nil {
		return TransactionRequest{}, err
	}
	return tx, nil
}

func encodeTransactionReply(e *encbuf, tx TransactionReply) {
	e.u8(uint8(tx.Role))
	e.fixed16(tx.ID)
	e.u64(tx.Revision)
	if tx.RecoveryExpired {
		e.u8(1)
	} else {
		e.u8(0)
	}
	if tx.Role == TransactionRoleCoordinator {
		e.u8(uint8(tx.CoordinatorState))
	} else {
		e.u8(uint8(tx.TargetState))
	}
	e.u8(uint8(tx.RecordKind))
	e.u32(tx.SegmentIndex)
	e.bytes(tx.Record)
}

func decodeTransactionReply(d *deccur) (TransactionReply, error) {
	tx := TransactionReply{Role: TransactionRole(d.u8())}
	if tx.Role == TransactionRoleNone {
		return TransactionReply{}, errBadTransaction
	}
	tx.ID = distributedtxn.ID(d.fixed16())
	tx.Revision = d.u64()
	expired := d.u8()
	if expired > 1 {
		return TransactionReply{}, errBadPresence
	}
	tx.RecoveryExpired = expired == 1
	state := d.u8()
	if tx.Role == TransactionRoleCoordinator {
		tx.CoordinatorState = distributedtxn.CoordinatorState(state)
	} else if tx.Role == TransactionRoleTarget {
		tx.TargetState = distributedtxn.TargetState(state)
	}
	tx.RecordKind = TransactionRecordKind(d.u8())
	tx.SegmentIndex = d.u32()
	tx.Record = d.slice()
	if d.bad() {
		return TransactionReply{}, d.why
	}
	if err := validateTransactionReply(tx); err != nil {
		return TransactionReply{}, err
	}
	return tx, nil
}

// EncodeRequest writes req as one framed message. It is deterministic: equal
