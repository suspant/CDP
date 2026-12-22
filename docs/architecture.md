# Data lake, data lakehouse and master data in core banking

## How they differ

| | Data lake | Data lakehouse | Master data (MDM) |
|---|---|---|---|
| Question it answers | "What exactly did the core system send us?" | "What are the trusted numbers?" | "Who is this customer, really?" |
| Content | Every raw record and change, as received | Cleaned, typed tables and business marts | One golden record per real customer, plus links to every source record |
| Structure | Applied when read (schema-on-read) | Enforced when written, with transactions and updates | Enforced, with matching and survivorship rules |
| Data quality | None, on purpose | Validated; bad rows are quarantined | Highest; unclear matches go to a person |
| Changes | Append only | Upserts and deletes | Rebuilt or merged as sources change |
| Typical users | Data engineers, auditors | Analysts, reporting, risk, data science | Every system that needs one view of the customer |
| Banking example | The original transaction message, kept for audit | Daily net flow per branch | Customers 101 and 102 are the same person |
| Main risk | Becomes a swamp nobody can use | More engineering effort | A wrong merge shows one customer another's data |

They are not alternatives. A lakehouse is a lake with reliable tables on top, and master data is a discipline applied
to the clean layer. Bronze, silver and gold are the steps between them.

## Where each one lives in this project

| Layer | MySQL schema | Role | Written by |
|---|---|---|---|
| Bronze | `bronze` | Data lake: raw JSON, append only | Spark and Flink |
| Silver | `silver` | Lakehouse: clean, typed, one current row per key | Spark and Flink |
| Master | `mdm` | Golden customers, cross-reference, review list | Spark |
| Gold | `gold` | Lakehouse: business-ready marts; `rt_*` tables are live | Spark; Flink for `rt_*` |
| Control | `ops` | Batch history and watermarks | Spark |

**MySQL as the store.** All layers are in MySQL, as required. This gives the lake and lakehouse *design*, not their
storage economics: a true lake keeps files (Parquet, Iceberg or Delta) on object storage, which is far cheaper for years
of history and faster for large scans. Bronze will outgrow MySQL first. When it does, move bronze to Iceberg and keep
silver, mdm and gold in MySQL. Only the bronze reads and writes change.

## Data flow

```
                 ┌── BATCH ── Spark (Scala), JDBC, one consistent SCN ───────┐
Oracle core ─────┤                                                           ├─> bronze ─> silver ─> mdm ─> gold
                 └── REAL TIME ── redo log ─> Debezium ─> Kafka ─> Flink ────┘                 └──────> gold.rt_*
```

| | Batch | Real time |
|---|---|---|
| Delay | One schedule interval | Seconds |
| Reads | Rows with a newer `updated_at` (`incremental`) or all rows (`full`) | Every committed change |
| Sees deletes | Only in `full` mode | Yes |
| Produces | Silver, golden customers, customer 360, branch summary | Silver, one-minute channel activity, fraud alerts |
| Why keep it | Heavy joins, history, reconciliation, repair | Alerts and current balances |

## Design decisions

**Batch and stream write the same silver tables.** Each row carries the Oracle SCN (commit number) it came from. An
upsert only applies if its SCN is not older than the stored one, so writers can overlap, repeat or arrive late without
undoing newer data. Both paths call the same cleaning code (`common`), so they cannot disagree on format.

**Batch reads are consistent.** Every table is read `AS OF SCN` the same point, so a transaction never appears without
its account. A very long read can fail with ORA-01555 if Oracle's undo retention is too short.

**Late commits.** Incremental runs re-read the hour before the watermark, because a long transaction can commit with an
older `updated_at`. Raise `OVERLAP_MINUTES` if transactions can stay open longer.

**Rejected rows** go to `silver.rejected_records` with a reason. If a good version was already in silver, it stays.

**Deletes** are soft (`is_deleted = 1`). The last known values are kept.

**Streaming is at-least-once with keyed upserts**, so replays leave the same result.

**Matching rules** (`CustomerMaster.scala`): same national ID; or same email and birth date; or same phone, birth date
and name. Different national IDs are never merged; those groups go to `mdm.steward_review`. For each field, a verified
record wins, then the newest. `golden_id` is the lowest customer ID in the group, so it changes if a lower ID joins later:
do not store it permanently in other systems without following `mdm.customer_xref`.

## Before production

This is a working development stack, not a hardened one. Still needed:

- **Security.** National IDs, phones and emails are stored in clear text, including in bronze. Add encryption or masking,
  TLS, per-role access, and a secret manager in place of `.env`.
- **Availability.** Kafka and Flink run as single nodes. Use replicated Kafka and Flink high availability. Without Flink HA,
  losing the job manager also loses window and velocity state, and the counts for that minute can be too low.
- **Oracle.** Have a DBA approve archive logging, supplemental logging and the CDC account. Archive logs must outlive the
  longest Debezium outage; otherwise a new snapshot is needed.
- **Retention.** Partition and purge bronze. Every full batch adds a complete copy.
- **Rules.** The fraud limits and matching rules are examples. The amount limit ignores currency.
- **Operations.** Add a scheduler (cron, Airflow) for the batch, and alerts on `ops.batch_runs` failures, Kafka lag and
  rejection counts.
