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

**Matching rules** (`CustomerMaster.scala`), comparing national ID, email and phone by keyed hash: same national ID; or same email and birth date; or same phone, birth date
and name. Different national IDs are never merged; those groups go to `mdm.steward_review`. For each field, a verified
record wins, then the newest. `golden_id` is the lowest customer ID in the group, so it changes if a lower ID joins later:
do not store it permanently in other systems without following `mdm.customer_xref`.

## Personal data

National ID, phone and email are protected in every store after Oracle. Spark and Flink use the same classes in `common`.

| Place | What it holds | Protected by |
|---|---|---|
| Kafka, customer topic | Encrypted source value, in both the before and after image | `EncryptPii`, inside the Debezium connector |
| `bronze.*` payloads | Encrypted source value | `Protection.scala` for Spark; the connector for the stream, checked again by Flink |
| `silver.rejected_records` payloads | Encrypted source value | Copied from the encrypted input |
| `silver.customers`, `mdm.customer_golden` | Encrypted clean value, keyed hash, masked value | `SilverTable.java` |
| `gold.customer_360` | Masked value only, such as `****0101` or `a***@example.com` | Copied from `mdm` |

An unreadable Kafka message is encrypted whole in bronze and in rejections, because nobody knows what is in it.

**Encryption** is AES-256-GCM. The nonce is derived from the value, so the same value always gives the same text. That is
what lets batch and stream write identical rows and makes replays harmless. The cost is that someone who can read the
tables can see that two values are equal, though not what they are.

**Matching** uses HMAC-SHA256 of the cleaned value under a second key. A plain hash would not do: there are few enough
phone numbers to hash them all and compare. Building `mdm` and `gold` never decrypts anything.

**Failures are loud.** A missing key, a wrong key or a plain value where an encrypted one is expected stops the job. It
does not fall back to plain text, and it does not reject every customer.

### What is still plain text

- **Oracle**, its redo logs and its archive logs.
- **Names, birth dates, addresses and cities**, in every layer. `gold.customer_360` shows the full name.
- **Part of each masked value**: up to the last four characters, or an email's first letter and domain.
- **Network traffic from Oracle** to Spark and to the connector, until TLS is added.
- **Memory** of the connector, Spark and Flink while they work. Flink's checkpoints hold only encrypted values.
- **Messages put on Kafka by anything other than the connector.** Flink encrypts them, but the topic keeps them as sent.
- **Oracle's own SQL text**, if someone turns on `log.mining.include.redo.sql` in the connector. Leave it off.
- **Data written before this protection existed**, including in backups.
- **New source columns** with personal data, until they are added to `PiiField.java`.

### Changing a key

There is no in-place key change yet. Everything derived from Oracle can be rebuilt: stop the jobs, empty Kafka and the
MySQL layers, set the new keys, then run a full batch and a new connector snapshot. To keep old bronze history readable,
keep the old encryption key. `v1` in the stored text leaves room for a later format that supports several keys.

## Before production

This is a working development stack, not a hardened one. Still needed:

- **Security.** Add TLS on every connection, per-role access, and a secret manager in place of `.env`. Decide whether
  names, birth dates and addresses need the same protection as national IDs, phones and emails.
- **Availability.** Kafka and Flink run as single nodes. Use replicated Kafka and Flink high availability. Without Flink HA,
  losing the job manager also loses window and velocity state, and the counts for that minute can be too low.
- **Oracle.** Have a DBA approve archive logging, supplemental logging and the CDC account. Archive logs must outlive the
  longest Debezium outage; otherwise a new snapshot is needed.
- **Retention.** Partition and purge bronze. Every full batch adds a complete copy.
- **Rules.** The fraud limits and matching rules are examples. The amount limit ignores currency.
- **Operations.** Add a scheduler (cron, Airflow) for the batch, and alerts on `ops.batch_runs` failures, Kafka lag and
  rejection counts.
