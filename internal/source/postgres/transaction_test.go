package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"

	"github.com/vietthanh1999/cdconnector/internal/config"
)

func beginTransaction(id uint32) MappedMessage {
	return MappedMessage{Begin: &pglogrepl.BeginMessage{Xid: id, FinalLSN: 10}}
}

func insertRow(id string) MappedMessage {
	return MappedMessage{Insert: &OutboxRow{ID: []byte(id)}}
}

func commitTransaction() MappedMessage {
	return MappedMessage{Commit: &pglogrepl.CommitMessage{CommitLSN: 10, TransactionEndLSN: 20, CommitTime: time.Unix(100, 0)}}
}

func expectPendingRows(t *testing.T, b *transactionBuffer, msgs ...MappedMessage) {
	t.Helper()
	for _, msg := range msgs {
		if tx, err := b.consumeMessage(msg); tx != nil || err != nil {
			t.Fatalf("unexpected transaction %v or error %v", tx, err)
		}
	}
}

func TestTransactionRelease(t *testing.T) {
	b := transactionBuffer{limits: TransactionLimits{MaxRows: 2, MaxBytes: 3}}
	expectPendingRows(t, &b, beginTransaction(41), commitTransaction()) // No matching rows.
	expectPendingRows(t, &b, beginTransaction(42), insertRow("a"), insertRow("bc"))
	tx, err := b.consumeMessage(commitTransaction())
	if err != nil || tx == nil || tx.XID != 42 || tx.EndLSN != 20 || !tx.CommitTime.Equal(time.Unix(100, 0)) {
		t.Fatalf("transaction %v, error %v", tx, err)
	}
	expectPendingRows(t, &b, beginTransaction(43), insertRow("xyz"))
	if len(tx.Rows) != 2 || string(tx.Rows[0].ID) != "a" || string(tx.Rows[1].ID) != "bc" {
		t.Fatal("released rows were reordered or overwritten")
	}
}

func TestTransactionLimits(t *testing.T) {
	for _, tc := range []struct {
		name          string
		limits        TransactionLimits
		first, second string
	}{
		{"rows", TransactionLimits{MaxRows: 1, MaxBytes: 10}, "", ""},
		{"bytes", TransactionLimits{MaxRows: 3, MaxBytes: 3}, "ab", "cd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := transactionBuffer{limits: tc.limits}
			expectPendingRows(t, &b, beginTransaction(1), insertRow(tc.first))
			tx, err := b.consumeMessage(insertRow(tc.second))
			if tx != nil || !errors.Is(err, ErrTransactionLimit) || b.rows != nil || b.begin != nil || b.bytes != 0 {
				t.Fatalf("transaction %v, error %v, buffer %v", tx, err, b)
			}
			if tx, err := b.consumeMessage(commitTransaction()); tx != nil || err == nil {
				t.Fatal("released partial transaction")
			}
		})
	}
}

func TestTransactionCountsEveryField(t *testing.T) {
	row := OutboxRow{ID: []byte("a"), AggregateType: []byte("b"), AggregateID: []byte("c"), EventType: []byte("d"), EventVersion: []byte("1"), Payload: []byte("{}"), Timestamp: []byte("e"), Headers: []byte("{}")}
	b := transactionBuffer{limits: TransactionLimits{MaxRows: 1, MaxBytes: 9}}
	expectPendingRows(t, &b, beginTransaction(1))
	if tx, err := b.consumeMessage(MappedMessage{Insert: &row}); tx != nil || !errors.Is(err, ErrTransactionLimit) {
		t.Fatal("oversized row was accepted")
	}
}

func TestIncompleteTransaction(t *testing.T) {
	limits := TransactionLimits{MaxRows: 2, MaxBytes: 10}
	b := transactionBuffer{limits: limits}
	expectPendingRows(t, &b, beginTransaction(1), insertRow("pending"))
	fresh := transactionBuffer{limits: limits}
	if tx, err := fresh.consumeMessage(commitTransaction()); tx != nil || err == nil {
		t.Fatal("commit without a begin")
	}
	mismatch := commitTransaction()
	mismatch.Commit.CommitLSN++
	if tx, err := b.consumeMessage(mismatch); tx != nil || err == nil || b.rows != nil {
		t.Fatal("accepted mismatched commit")
	}
}

func TestInvalidTransactionLimits(t *testing.T) {
	for _, limits := range []TransactionLimits{{MaxRows: 1}, {MaxBytes: 1}, {MaxRows: -1, MaxBytes: 1}} {
		err := (&Connections{}).ReadTransactions(t.Context(), config.Source{}, config.Outbox{}, limits, nil, func(context.Context, Transaction) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "limits must be positive") {
			t.Fatalf("expected invalid limits error, got %v", err)
		}
	}
}

func TestOpenTransactionIgnoresKeepalive(t *testing.T) {
	progress := checkpoint.StartSession(100)
	progress.SetIdleHandler(func(idleLSN, _ uint64) error { return progress.UpdateCandidateLSN(idleLSN) })
	buffer := transactionBuffer{limits: TransactionLimits{MaxRows: 1, MaxBytes: 1}}
	if _, err := buffer.consumeMessage(MappedMessage{Begin: &pglogrepl.BeginMessage{Xid: 1, FinalLSN: 200}}); err != nil {
		t.Fatal(err)
	}
	if err := buffer.submitIdlePosition(progress, 300, 0); err != nil {
		t.Fatal(err)
	}
	if got := progress.ReadProgress(); got.CandidateLSN != 100 || got.ReadLSN != 100 {
		t.Fatalf("keepalive moved progress inside a transaction: %+v", got)
	}
	if _, err := buffer.consumeMessage(MappedMessage{Commit: &pglogrepl.CommitMessage{CommitLSN: 200, TransactionEndLSN: 210}}); err != nil {
		t.Fatal(err)
	}
	if err := buffer.submitIdlePosition(progress, 300, 0); err != nil {
		t.Fatal(err)
	}
	if got := progress.ReadProgress().CandidateLSN; got != 300 {
		t.Fatalf("candidate = %d after commit, want 300", got)
	}
}
