# Retry scheduler index

The scheduler polls by due time and breaks ties by delivery ID. The partial
B-tree `idx_retry_scheduled` stores `(next_attempt_at, id)` only for rows with
`status = 'retry_scheduled'`. SQLAlchemy renders that fixed status with
`literal_execute=True` so PostgreSQL can prove the index predicate even when
planning without parameter values. The cutoff and batch size stay bound.

## Benchmark

The comparison used a disposable PostgreSQL 18.4 database, SQLAlchemy 2.0.52
and Psycopg 3.3.4 through the application's async dialect. Of 100,000 synthetic
rows, every hundredth was scheduled for retry. The other rows were terminal
with a null retry time. After `ANALYZE`, each candidate index was tested
separately. One cutoff matched 504 rows with tied due times, and an earlier
cutoff matched none. The batch limit was 100.

For each query and plan mode, 18 selections on one connection warmed the
cache and let Psycopg prepare the statement (threshold 5). We inspected
`pg_prepared_statements` and ran `EXPLAIN (ANALYZE, BUFFERS) EXECUTE` on
that statement. Values below are median server execution times from seven
runs. Each transaction released its row locks before the next measurement.

| Index and status predicate | Auto, 100 rows | Forced generic, 100 rows | Forced generic, empty | Index size |
| --- | ---: | ---: | ---: | ---: |
| No scheduler index, bound status | 5.235 ms | 5.727 ms | 5.812 ms | — |
| Partial, bound status | 0.166 ms | 5.412 ms | 5.293 ms | 56 KiB |
| Partial, fixed status | 0.159 ms | 0.154 ms | 0.018 ms | 56 KiB |
| Full `(status, next_attempt_at, id)`, bound status | 0.170 ms | 0.162 ms | 0.032 ms | 5.61 MiB |

Automatic planning chose custom plans for this workload and could use the
partial index even with a bound status. Under forced generic planning,
the bound status needed a sequential scan and sort with the
partial index. The fixed predicate and the full composite alternative both
produced ordered index scans. The partial index achieved this with about 1%
of the composite index's storage.

## Verification on the migrated schema

With the same row distribution, the edited scheduler emitted these clauses
in the server-side prepared statement:

```sql
WHERE webhook_deliveries.status = 'retry_scheduled'
  AND webhook_deliveries.next_attempt_at <= $1::TIMESTAMP WITH TIME ZONE
ORDER BY webhook_deliveries.next_attempt_at, webhook_deliveries.id
LIMIT $2::INTEGER FOR UPDATE SKIP LOCKED
```

With `plan_cache_mode = force_generic_plan` on the verification connection,
the plan was `Limit → LockRows → Index Scan using idx_retry_scheduled`.
The 100-row and empty polls touched 202 and 2 shared buffers respectively.
These warm-cache measurements cover selection and row locking. They exclude
outbox writes, commit latency, and lock contention. Retry frequency,
data distribution, and cache state can change the result. The ordinary index
build in the migration blocks writes to the delivery table while it runs.
