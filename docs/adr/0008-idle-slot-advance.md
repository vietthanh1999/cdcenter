# 0008 · Advance idle slots from keepalives

Extends [ADR 0003](0003-delivery.md). PostgreSQL 15 and later omit transactions without published changes. If only outbox transactions move the slot, a quiet outbox on a busy database retains WAL until the disk fills.

Use a keepalive's WAL position as the candidate LSN when no received transaction is open, buffered or awaiting acknowledgment. Ignore it otherwise.

## Why the position is safe

- **It describes decoded WAL.** A logical WAL sender normally puts its `sentPtr` in the keepalive, which it sets to the end of a record only after decoding that record. When it skips an empty transaction under synchronous replication, it sends that transaction's end instead. See `WalSndKeepalive`, `XLogSendLogical` and `WalSndUpdateProgress` in [walsender.c](https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/replication/walsender.c).
- **Earlier commits arrive first.** Transactions are sent when their commit is decoded, on the same ordered connection as keepalives. Every published transaction that committed before the position has therefore already been received. The reader handles frames and keepalives in order on one goroutine.
- **Open transactions are kept.** A transaction is skipped after a reconnect only if its commit record precedes the confirmed position. Its inserts may precede it. PostgreSQL holds `restart_lsn` far enough back to decode them again. See `SnapBuildXactNeedsSkip` in [snapbuild.c](https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/replication/logical/snapbuild.c).

The WAL end in a data frame carries no such rule here and never counts as progress.

## Rules

- The ACK coordinator remains the only writer of the candidate. The reader offers a position together with the end of the last transaction it passed to the handler. The coordinator declines while any transaction is pending or that last one is unregistered.
- Raise the read LSN before the candidate to preserve `ReportedLSN ≤ CandidateLSN ≤ ReadLSN`.
- Ignore positions at or below current progress. After a reconnect the server rereads WAL from `restart_lsn` and can report older positions.
- Without a coordinator, keepalives change nothing.

A heartbeat table was rejected because it needs write access and adds events to the source database. Protocol versions that stream transactions in progress would need these rules reviewed.
