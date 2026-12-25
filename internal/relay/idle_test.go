package relay_test

import (
	"errors"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

func submitIdlePosition(t *testing.T, progress *checkpoint.Manager, idle, delivered uint64) {
	t.Helper()
	if err := progress.SubmitIdlePosition(idle, delivered); err != nil {
		t.Fatal(err)
	}
}

func TestIdlePositionWaitsForDelivery(t *testing.T) {
	c, progress := startCoordinator(t, 100, 100)
	submitIdlePosition(t, progress, 500, 0)
	checkCandidateLSN(t, progress, 500)
	submitIdlePosition(t, progress, 90, 0) // Old WAL reread after a reconnect.
	checkCandidateLSN(t, progress, 500)

	if err := progress.UpdateReadLSN(620); err != nil {
		t.Fatal(err)
	}
	// Delivered to the handler but not registered yet.
	submitIdlePosition(t, progress, 700, 620)
	checkCandidateLSN(t, progress, 500)
	registerTransaction(t, c, 620, 2)
	submitIdlePosition(t, progress, 900, 620)
	collectResult(t, c, 620, 0, nil)
	submitIdlePosition(t, progress, 900, 620)
	checkCandidateLSN(t, progress, 500)
	collectResult(t, c, 620, 1, nil)
	checkCandidateLSN(t, progress, 620)
	// A repeated position still counts once nothing is outstanding.
	submitIdlePosition(t, progress, 900, 620)
	checkCandidateLSN(t, progress, 900)
	if got := progress.ReadProgress(); got.ReportedLSN > got.CandidateLSN || got.CandidateLSN > got.ReadLSN {
		t.Fatalf("invalid order: %+v", got)
	}
}

func TestIdlePositionRequiresCoordinator(t *testing.T) {
	progress := checkpoint.StartSession(100)
	before := progress.ReadProgress()
	submitIdlePosition(t, progress, 500, 0)
	if got := progress.ReadProgress(); got != before {
		t.Fatalf("progress moved without a coordinator: %+v", got)
	}
}

// During shutdown a refused transaction stays registered and never completes.
func TestRefusedTransactionBlocksIdlePosition(t *testing.T) {
	c, progress := startCoordinator(t, 100, 140)
	registerTransaction(t, c, 120, 1)
	registerTransaction(t, c, 140, 1)
	collectResult(t, c, 120, 0, nil)
	submitIdlePosition(t, progress, 500, 140) // Refused without any result.
	checkCandidateLSN(t, progress, 120)
	collectResult(t, c, 140, 0, errors.New("refused"))
	submitIdlePosition(t, progress, 900, 140)
	checkCandidateLSN(t, progress, 120)
}
