# 0002 · Use PostgreSQL logical replication

The planned source uses an insert-only publication and a logical slot. This avoids periodic table scans and per-row publication flags. Operators must monitor retained WAL and establish a start point before live writes. Existing rows need an explicit replay plan.
