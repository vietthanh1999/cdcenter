// Package checkpoint tracks WAL progress for individual connector sessions.
package checkpoint

import (
	"errors"
	"sync"
)

var (
	ErrRegression    = errors.New("checkpoint: LSN would move backwards")
	ErrBeyondRead    = errors.New("checkpoint: candidate exceeds read position")
	ErrForeignReport = errors.New("checkpoint: report does not belong to this session")
)

// Progress is a consistent snapshot. ReportedLSN <= CandidateLSN <= ReadLSN.
type Progress struct {
	ReadLSN      uint64
	CandidateLSN uint64
	ReportedLSN  uint64
}

// Manager belongs to one connector session. Its methods are safe for concurrent use.
type Manager struct {
	mu       sync.Mutex
	progress Progress
}

// StartSession seeds all positions from the slot's confirmed LSN.
// On reconnect use a new manager so old reports cannot affect the new session.
func StartSession(confirmedLSN uint64) *Manager {
	return &Manager{progress: Progress{
		ReadLSN:      confirmedLSN,
		CandidateLSN: confirmedLSN,
		ReportedLSN:  confirmedLSN,
	}}
}

func (m *Manager) ReadProgress() Progress {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.progress
}

// UpdateReadLSN records consumed WAL, never the server's advertised WAL end.
func (m *Manager) UpdateReadLSN(lsn uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lsn < m.progress.ReadLSN {
		return ErrRegression
	}
	m.progress.ReadLSN = lsn
	return nil
}

// UpdateCandidateLSN accepts the end of a contiguous, fully acknowledged
// transaction prefix. The caller must establish that prefix before calling.
func (m *Manager) UpdateCandidateLSN(endLSN uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if endLSN < m.progress.CandidateLSN {
		return ErrRegression
	}
	if endLSN > m.progress.ReadLSN {
		return ErrBeyondRead
	}
	m.progress.CandidateLSN = endLSN
	return nil
}

// Report captures the exact boundary selected for one feedback write.
type Report struct {
	session *Manager
	lsn     uint64
}

// BuildProgressReport does not advance reported progress.
func (m *Manager) BuildProgressReport() Report {
	return Report{session: m, lsn: m.ReadProgress().CandidateLSN}
}

// GetLSN returns the position to send to PostgreSQL.
func (r Report) GetLSN() uint64 { return r.lsn }

// UpdateReportedLSN records a successful feedback write, even if the candidate
// advanced during the write. It does not imply durable confirmation by the slot.
func (m *Manager) UpdateReportedLSN(sent Report) error {
	if sent.session != m {
		return ErrForeignReport
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if sent.lsn < m.progress.ReportedLSN {
		return ErrRegression
	}
	m.progress.ReportedLSN = sent.lsn
	return nil
}
