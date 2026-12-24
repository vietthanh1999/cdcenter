package checkpoint_test

import (
	"errors"
	"sync"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

func checkProgress(t *testing.T, m *checkpoint.Manager, read, candidate, reported uint64) {
	t.Helper()
	want := checkpoint.Progress{ReadLSN: read, CandidateLSN: candidate, ReportedLSN: reported}
	if got := m.ReadProgress(); got != want {
		t.Fatalf("progress = %+v, want %+v", got, want)
	}
}

func TestReadPositionDoesNotAdvanceCheckpoint(t *testing.T) {
	m := checkpoint.StartSession(100)
	checkProgress(t, m, 100, 100, 100)
	if err := m.UpdateReadLSN(150); err != nil {
		t.Fatal(err)
	}
	checkProgress(t, m, 150, 100, 100)
	if err := m.UpdateCandidateLSN(120); err != nil {
		t.Fatal(err)
	}
	report := m.BuildProgressReport()
	if got := report.GetLSN(); got != 120 {
		t.Fatalf("feedback LSN = %d, want 120", got)
	}
	if err := m.UpdateCandidateLSN(140); err != nil {
		t.Fatal(err)
	}
	// No successful feedback yet. A retry can still use the original report.
	checkProgress(t, m, 150, 140, 100)
	if err := m.UpdateReportedLSN(report); err != nil {
		t.Fatal(err)
	}
	checkProgress(t, m, 150, 140, 120)
}

func TestProgressRejectsRegressions(t *testing.T) {
	m := checkpoint.StartSession(100)
	old := m.BuildProgressReport()
	for range 2 {
		if err := m.UpdateReadLSN(150); err != nil {
			t.Fatal(err)
		}
		if err := m.UpdateCandidateLSN(120); err != nil {
			t.Fatal(err)
		}
		if err := m.UpdateReportedLSN(m.BuildProgressReport()); err != nil {
			t.Fatal(err)
		}
		checkProgress(t, m, 150, 120, 120)
	}
	for _, tc := range []struct {
		name   string
		update func() error
		want   error
	}{
		{"read regression", func() error { return m.UpdateReadLSN(149) }, checkpoint.ErrRegression},
		{"candidate regression", func() error { return m.UpdateCandidateLSN(119) }, checkpoint.ErrRegression},
		{"candidate beyond read", func() error { return m.UpdateCandidateLSN(151) }, checkpoint.ErrBeyondRead},
		{"late report", func() error { return m.UpdateReportedLSN(old) }, checkpoint.ErrRegression},
		{"empty report", func() error { return m.UpdateReportedLSN(checkpoint.Report{}) }, checkpoint.ErrForeignReport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.update(); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			checkProgress(t, m, 150, 120, 120)
		})
	}
}

func TestIndependentConnectorSessions(t *testing.T) {
	orders := checkpoint.StartSession(100)
	payments := checkpoint.StartSession(100)
	if err := orders.UpdateReadLSN(200); err != nil {
		t.Fatal(err)
	}
	if err := orders.UpdateCandidateLSN(180); err != nil {
		t.Fatal(err)
	}
	checkProgress(t, payments, 100, 100, 100)
	if err := payments.UpdateReadLSN(210); err != nil {
		t.Fatal(err)
	}
	if err := payments.UpdateCandidateLSN(190); err != nil {
		t.Fatal(err)
	}
	if err := payments.UpdateReportedLSN(orders.BuildProgressReport()); !errors.Is(err, checkpoint.ErrForeignReport) {
		t.Fatalf("foreign report: %v", err)
	}
	checkProgress(t, payments, 210, 190, 100)
	checkProgress(t, orders, 200, 180, 100)
}

func TestConcurrentProgressUpdates(t *testing.T) {
	m := checkpoint.StartSession(0)
	var wg sync.WaitGroup
	for i := uint64(1); i <= 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, err := range []error{m.UpdateReadLSN(i), m.UpdateCandidateLSN(i), m.UpdateReportedLSN(m.BuildProgressReport())} {
				if err != nil && !errors.Is(err, checkpoint.ErrRegression) {
					t.Error(err)
				}
			}
			p := m.ReadProgress()
			if p.ReportedLSN > p.CandidateLSN || p.CandidateLSN > p.ReadLSN {
				t.Errorf("inconsistent progress: %+v", p)
			}
		}()
	}
	wg.Wait()
	checkProgress(t, m, 64, 64, 64)
}
