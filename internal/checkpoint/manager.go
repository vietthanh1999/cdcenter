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
	idle     IdleHandler
}

// IdleHandler decides whether an idle position becomes the candidate LSN.
// deliveredLSN ends the latest transaction passed to the event handler, or is 0.
type IdleHandler func(idleLSN, deliveredLSN uint64) error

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

// UpdateReadLSN records consumed WAL, never the WAL end advertised in a data frame.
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
// transaction prefix, or an idle position with nothing left to acknowledge. The caller must establish that prefix before calling.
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

// SetIdleHandler connects the session's only candidate writer. Without one, idle
// positions never change progress.
func (m *Manager) SetIdleHandler(handle IdleHandler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.idle = handle
}

// SubmitIdlePosition offers a keepalive position to the candidate writer. The
// reader may call it only with no transaction open, after every transaction that
// ends at or before idleLSN reached the event handler. Positions at or below the
// candidate are ignored, since a server rereading old WAL can report them.
func (m *Manager) SubmitIdlePosition(idleLSN, deliveredLSN uint64) error {
	m.mu.Lock()
	handle := m.idle
	if handle == nil || idleLSN <= m.progress.CandidateLSN {
		m.mu.Unlock()
		return nil
	}
	// The candidate may not pass the read position, so move that first.
	m.progress.ReadLSN = max(m.progress.ReadLSN, idleLSN)
	m.mu.Unlock()
	// The handler locks its own state before this manager. Holding mu here would
	// reverse that order.
	return handle(idleLSN, deliveredLSN)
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
