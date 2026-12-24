package relay_test

import (
	"errors"
	"sync"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

func startCoordinator(t *testing.T, confirmed, read uint64) (*relay.Coordinator, *checkpoint.Manager) {
	t.Helper()
	progress := checkpoint.StartSession(confirmed)
	if err := progress.UpdateReadLSN(read); err != nil {
		t.Fatal(err)
	}
	return relay.StartCoordinator("orders", progress), progress
}

func buildTransactionRef(endLSN uint64) relay.TransactionRef {
	return relay.TransactionRef{Connector: "orders", XID: uint32(endLSN) + 1000, EndLSN: endLSN}
}

func registerTransaction(t *testing.T, c *relay.Coordinator, endLSN uint64, rows int) {
	t.Helper()
	if err := c.RegisterTransaction(buildTransactionRef(endLSN), rows); err != nil {
		t.Fatal(err)
	}
}

func collectResult(t *testing.T, c *relay.Coordinator, endLSN uint64, index int, failure error) {
	t.Helper()
	result := relay.DeliveryResult{Transaction: buildTransactionRef(endLSN), Index: index, EventID: "same", Err: failure}
	if err := c.ApplyDeliveryResult(result); err != nil {
		t.Fatal(err)
	}
}

func checkCandidateLSN(t *testing.T, progress *checkpoint.Manager, want uint64) {
	t.Helper()
	if got := progress.ReadProgress().CandidateLSN; got != want {
		t.Fatalf("candidate LSN = %d, want %d", got, want)
	}
}

func TestCheckpointWaitsForEarlierTransaction(t *testing.T) {
	c, progress := startCoordinator(t, 102, 104)
	registerTransaction(t, c, 103, 2)
	registerTransaction(t, c, 104, 1)
	collectResult(t, c, 104, 0, nil)
	checkCandidateLSN(t, progress, 102)
	// Repeating one row must not stand in for the missing row.
	collectResult(t, c, 103, 1, nil)
	collectResult(t, c, 103, 1, nil)
	checkCandidateLSN(t, progress, 102)
	collectResult(t, c, 103, 0, nil)
	checkCandidateLSN(t, progress, 104)
	// Late duplicates, including failures, cannot reverse finished work.
	collectResult(t, c, 103, 0, nil)
	collectResult(t, c, 104, 0, errors.New("late failure"))
	checkCandidateLSN(t, progress, 104)
}

func TestFailedRowBlocksCheckpointUntilRetrySucceeds(t *testing.T) {
	c, progress := startCoordinator(t, 102, 104)
	registerTransaction(t, c, 103, 2)
	registerTransaction(t, c, 104, 1)
	failure := errors.New("broker rejected record")
	collectResult(t, c, 103, 0, failure)
	collectResult(t, c, 103, 1, nil)
	collectResult(t, c, 103, 1, failure)
	collectResult(t, c, 104, 0, nil)
	checkCandidateLSN(t, progress, 102)
	collectResult(t, c, 103, 0, nil)
	checkCandidateLSN(t, progress, 104)
}

func TestEmptyTransactionsAdvanceInOrder(t *testing.T) {
	c, progress := startCoordinator(t, 100, 110)
	registerTransaction(t, c, 101, 0)
	checkCandidateLSN(t, progress, 101)
	registerTransaction(t, c, 102, 1)
	registerTransaction(t, c, 103, 0)
	checkCandidateLSN(t, progress, 101)
	collectResult(t, c, 102, 0, nil)
	checkCandidateLSN(t, progress, 103)
}

func TestCoordinatorRejectsInvalidInput(t *testing.T) {
	c, progress := startCoordinator(t, 100, 105)
	registerTransaction(t, c, 103, 1)
	registerTransaction(t, c, 104, 1)
	foreign := relay.TransactionRef{Connector: "payments", XID: 1105, EndLSN: 105}
	wrongXID := relay.TransactionRef{Connector: "orders", XID: 1, EndLSN: 103}
	for _, tc := range []struct {
		name   string
		update func() error
		want   error
	}{
		{"duplicate registration", func() error { return c.RegisterTransaction(buildTransactionRef(104), 1) }, relay.ErrTransactionOrder},
		{"earlier registration", func() error { return c.RegisterTransaction(buildTransactionRef(102), 0) }, relay.ErrTransactionOrder},
		{"beyond read position", func() error { return c.RegisterTransaction(buildTransactionRef(106), 0) }, checkpoint.ErrBeyondRead},
		{"foreign registration", func() error { return c.RegisterTransaction(foreign, 0) }, relay.ErrForeignConnector},
		{"negative row count", func() error { return c.RegisterTransaction(buildTransactionRef(105), -1) }, relay.ErrInvalidRowCount},
		{"foreign result", func() error { return c.ApplyDeliveryResult(relay.DeliveryResult{Transaction: foreign}) }, relay.ErrForeignConnector},
		{"mismatched transaction ID", func() error { return c.ApplyDeliveryResult(relay.DeliveryResult{Transaction: wrongXID}) }, relay.ErrUnknownTransaction},
		{"unregistered result", func() error {
			return c.ApplyDeliveryResult(relay.DeliveryResult{Transaction: buildTransactionRef(105)})
		}, relay.ErrUnknownTransaction},
		{"negative row", func() error {
			return c.ApplyDeliveryResult(relay.DeliveryResult{Transaction: buildTransactionRef(103), Index: -1})
		}, relay.ErrInvalidRow},
		{"row out of range", func() error {
			return c.ApplyDeliveryResult(relay.DeliveryResult{Transaction: buildTransactionRef(103), Index: 1})
		}, relay.ErrInvalidRow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.update(); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			checkCandidateLSN(t, progress, 100)
		})
	}
	// Rejected input leaves registered transactions and later registrations usable.
	registerTransaction(t, c, 105, 0)
	collectResult(t, c, 103, 0, nil)
	collectResult(t, c, 104, 0, nil)
	checkCandidateLSN(t, progress, 105)
}

func TestConcurrentResultsAdvanceCheckpoint(t *testing.T) {
	const transactions, rows = 32, 8
	c, progress := startCoordinator(t, 0, transactions)
	for lsn := uint64(1); lsn <= transactions; lsn++ {
		registerTransaction(t, c, lsn, rows)
	}
	var wg sync.WaitGroup
	for lsn := uint64(1); lsn <= transactions; lsn++ {
		for row := range rows {
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					result := relay.DeliveryResult{Transaction: buildTransactionRef(lsn), Index: row}
					// Transaction 1 holds the prefix until every other result arrives.
					if lsn == 1 && row == 0 {
						return
					}
					if err := c.ApplyDeliveryResult(result); err != nil {
						t.Error(err)
					}
				}()
			}
		}
	}
	wg.Wait()
	checkCandidateLSN(t, progress, 0)
	collectResult(t, c, 1, 0, nil)
	checkCandidateLSN(t, progress, transactions)
}

// The prefix advances and releases state while later transactions register.
func TestRegisterTransactionsDuringCallbacks(t *testing.T) {
	const transactions, rows = 256, 4
	c, progress := startCoordinator(t, 0, transactions)
	var wg sync.WaitGroup
	for lsn := uint64(1); lsn <= transactions; lsn++ {
		registerTransaction(t, c, lsn, rows)
		for row := range rows {
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					result := relay.DeliveryResult{Transaction: buildTransactionRef(lsn), Index: row}
					if err := c.ApplyDeliveryResult(result); err != nil {
						t.Error(err)
					}
				}()
			}
		}
	}
	wg.Wait()
	checkCandidateLSN(t, progress, transactions)
}
