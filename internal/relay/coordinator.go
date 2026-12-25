package relay

import (
	"errors"
	"sort"
	"sync"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

var (
	ErrTransactionOrder   = errors.New("relay: transactions must be registered in commit order")
	ErrUnknownTransaction = errors.New("relay: transaction is not registered with this coordinator")
	ErrForeignConnector   = errors.New("relay: transaction belongs to another connector")
	ErrInvalidRow         = errors.New("relay: row is outside the registered transaction")
	ErrInvalidRowCount    = errors.New("relay: row count must not be negative")
)

// Coordinator advances one connector session through its contiguous prefix of
// fully delivered transactions. It must be the only writer of the candidate LSN.
// Its methods are safe for concurrent use and never wait on I/O.
type Coordinator struct {
	mu         sync.Mutex
	connector  string
	progress   *checkpoint.Manager
	registered uint64 // Latest registered transaction end or accepted idle position.
	pending    []pendingTransaction
}

type pendingTransaction struct {
	ref         TransactionRef
	delivered   []bool
	outstanding int
}

// StartCoordinator begins at the session's candidate LSN. On reconnect use a new
// coordinator with a new checkpoint session. The coordinator also decides on the
// idle positions that the session's reader offers.
func StartCoordinator(connector string, progress *checkpoint.Manager) *Coordinator {
	c := &Coordinator{
		connector:  connector,
		progress:   progress,
		registered: progress.ReadProgress().CandidateLSN,
	}
	progress.SetIdleHandler(c.applyIdlePosition)
	return c
}

// applyIdlePosition moves the candidate only when every delivered transaction is
// registered and acknowledged. Otherwise a later keepalive offers a new position.
func (c *Coordinator) applyIdlePosition(idleLSN, deliveredLSN uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pending) > 0 || deliveredLSN > c.registered || idleLSN <= c.registered {
		return nil
	}
	if err := c.progress.UpdateCandidateLSN(idleLSN); err != nil {
		return err
	}
	c.registered = idleLSN
	return nil
}

// RegisterTransaction must precede submission, since callbacks can run inline.
// Call it in commit order after recording the read position. A transaction with
// no rows needs no delivery but still waits for earlier transactions.
func (c *Coordinator) RegisterTransaction(ref TransactionRef, rowCount int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case ref.Connector != c.connector:
		return ErrForeignConnector
	case rowCount < 0:
		return ErrInvalidRowCount
	case ref.EndLSN <= c.registered:
		return ErrTransactionOrder
	case ref.EndLSN > c.progress.ReadProgress().ReadLSN:
		return checkpoint.ErrBeyondRead
	}
	c.pending = append(c.pending, pendingTransaction{ref: ref, delivered: make([]bool, rowCount), outstanding: rowCount})
	c.registered = ref.EndLSN
	return c.advanceCheckpoint()
}

// ApplyDeliveryResult counts the first success of each row. A failed row stays
// outstanding until a retry of the same row succeeds. Results at or below the
// checkpoint are late duplicates and have no effect.
func (c *Coordinator) ApplyDeliveryResult(result DeliveryResult) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	ref := result.Transaction
	if ref.Connector != c.connector {
		return ErrForeignConnector
	}
	if ref.EndLSN <= c.progress.ReadProgress().CandidateLSN {
		return nil
	}
	i := sort.Search(len(c.pending), func(i int) bool { return c.pending[i].ref.EndLSN >= ref.EndLSN })
	if i == len(c.pending) || c.pending[i].ref != ref {
		return ErrUnknownTransaction
	}
	tx := &c.pending[i]
	if result.Index < 0 || result.Index >= len(tx.delivered) {
		return ErrInvalidRow
	}
	if result.Err != nil || tx.delivered[result.Index] {
		return nil
	}
	tx.delivered[result.Index] = true
	tx.outstanding--
	return c.advanceCheckpoint()
}

// Called with mu held.
func (c *Coordinator) advanceCheckpoint() error {
	completed := 0
	for completed < len(c.pending) && c.pending[completed].outstanding == 0 {
		completed++
	}
	if completed == 0 {
		return nil
	}
	if err := c.progress.UpdateCandidateLSN(c.pending[completed-1].ref.EndLSN); err != nil {
		return err
	}
	// Release row state now rather than when append reallocates the array.
	clear(c.pending[:completed])
	c.pending = c.pending[completed:]
	return nil
}
