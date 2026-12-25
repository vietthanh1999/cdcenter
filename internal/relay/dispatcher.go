package relay

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io"
	"sync"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// SourceRecord is one committed event with its position in the source transaction.
type SourceRecord struct {
	Transaction TransactionRef
	Index       int
	Event       outbox.Event
}

// WorkerLimits fixes the worker count and the number of records they may hold.
type WorkerLimits struct {
	Workers int
	// Capacity counts queued and active records across all workers.
	Capacity int
}

// ValidateLimits requires room for at least one record per worker.
func (l WorkerLimits) ValidateLimits() error {
	if l.Workers <= 0 {
		return errors.New("relay: worker count must be positive")
	}
	if l.Capacity < l.Workers {
		return errors.New("relay: worker capacity must be at least the worker count")
	}
	return nil
}

// ProcessRecords distributes records by aggregate and calls process from a fixed
// set of workers. Records of one aggregate run one at a time in input order.
// process must be safe for concurrent use, honor cancellation and return only
// when the next record of the same aggregate may start.
//
// It returns nil once records is closed and every record succeeded. The first
// process error or a canceled context stops all workers and drops queued
// records, so the processed records of each aggregate are always a prefix of
// its input. All workers have exited on return. The sender must stop separately,
// since records is no longer read after an error.
func ProcessRecords(ctx context.Context, limits WorkerLimits, records <-chan SourceRecord, process func(context.Context, SourceRecord) error) error {
	if err := limits.ValidateLimits(); err != nil {
		return err
	}
	if records == nil || process == nil {
		return errors.New("relay: record channel and processor are required")
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		workers  sync.WaitGroup
		failOnce sync.Once
		failure  error
	)
	queues := make([]chan SourceRecord, limits.Workers)
	for i := range queues {
		share := limits.Capacity / limits.Workers
		if i < limits.Capacity%limits.Workers {
			share++
		}
		// The active record uses one place of the worker's share.
		queue := make(chan SourceRecord, share-1)
		queues[i] = queue
		workers.Add(1)
		go func() {
			defer workers.Done()
			for record := range queue {
				// Checked per record because a queue can still hold work after cancellation.
				if workCtx.Err() != nil {
					return
				}
				if err := process(workCtx, record); err != nil {
					failOnce.Do(func() { failure = err })
					cancel()
					return
				}
			}
		}()
	}

	sendRecords(workCtx, records, queues)
	for _, queue := range queues {
		close(queue)
	}
	workers.Wait()
	if failure != nil {
		return failure
	}
	return ctx.Err()
}

func sendRecords(ctx context.Context, records <-chan SourceRecord, queues []chan SourceRecord) {
	for {
		select {
		case <-ctx.Done():
			return
		case record, ok := <-records:
			if !ok {
				return
			}
			select {
			case <-ctx.Done():
				return
			case queues[resolveRecordWorker(record.Event, len(queues))] <- record:
			}
		}
	}
}

// resolveRecordWorker maps an aggregate to a worker index. The length prefix
// keeps type and ID boundaries distinct.
func resolveRecordWorker(event outbox.Event, workers int) int {
	hash := fnv.New64a()
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(event.AggregateType)))
	hash.Write(length[:])
	io.WriteString(hash, event.AggregateType)
	io.WriteString(hash, event.AggregateID)
	return int(hash.Sum64() % uint64(workers))
}
