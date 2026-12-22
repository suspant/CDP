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

| Layer | Stored in | Role | Written by |
|---|---|---|---|
| Bronze | Iceberg `lake.bronze` | Data lake: raw JSON, append only | Spark and Flink |
| Silver | MySQL `silver` | Lakehouse: clean, typed, one current row per key | Spark and Flink |
| Master | MySQL `mdm` | Golden customers, cross-reference, review list | Spark |
| Gold | MySQL `gold` | Lakehouse: business-ready marts; `rt_*` tables are live | Spark; Flink for `rt_*` |
| Control | MySQL `ops` | Batch history and watermarks | Spark |

**Two stores.** Raw history only grows, and is written once and rarely read, so bronze is in Apache Iceberg: compressed
Parquet files that can sit on cheap storage. Silver, master data and gold hold current values that are updated by key and
looked up quickly, which is what MySQL is good at.

| Iceberg table | One row per | Partitioned by |
|---|---|---|
| `bronze.batch_raw` | Source row per batch run | Source table, day |
| `bronze.cdc_raw` | Kafka message | Source table, Kafka partition, day |

The tables are defined in `BronzeTables.java`. The files are in the `warehouse` volume. MySQL schema `iceberg_catalog` holds
only the pointer to each table's current version; changing that pointer is what makes a commit atomic when Spark and
Flink write at the same time. Iceberg 1.12.0 is used because it supports both Spark 4.0 and Flink 1.20.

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

**Streaming to MySQL is at-least-once with keyed upserts**, so replays leave the same result.

**Bronze has no duplicates, although Iceberg has no primary key.** The Kafka position identifies a change. Three rules
replace the key that MySQL enforced:

- Flink commits bronze files together with a checkpoint. After a crash it resumes from that checkpoint, so nothing is
  committed twice.
- A Flink job that starts without its state asks bronze for the highest stored offset of each Kafka partition. It reads
  from there, or from the committed Kafka offset if that is earlier, and writes only newer messages to bronze. Reading
  Kafka again from the start therefore repairs silver and leaves bronze unchanged.
- A Spark batch appends each table in one commit under its own `batch_id`. A failed run stays in bronze under that ID and is
  never read again, as before.

If Kafka itself is recreated its offsets restart at 0, and bronze skips messages until they pass the stored offsets.
Clear `bronze.cdc_raw` when you recreate Kafka. Do not stop Flink with `--drain`: rows after the last checkpoint would not be
committed.

**Bronze needs maintenance.** Flink adds small files at every checkpoint. `spark-batch maintain` merges them and expires old
table versions. It never removes rows.

**Matching rules** (`CustomerMaster.scala`), comparing national ID, email and phone by keyed hash: same national ID; or same email and birth date; or same phone, birth date
and name. Different national IDs are never merged; those groups go to `mdm.steward_review`. For each field, a verified
record wins, then the newest. `golden_id` is the lowest customer ID in the group, so it changes if a lower ID joins later:
do not store it permanently in other systems without following `mdm.customer_xref`.

## Personal data

National ID, phone and email are protected in every store after Oracle. Spark and Flink use the same classes in `common`.

| Place | What it holds | Protected by |
|---|---|---|
| Kafka, customer topic | Encrypted source value, in both the before and after image | `EncryptPii`, inside the Debezium connector |
| Iceberg `bronze.*` payloads | Encrypted source value | `Protection.scala` for Spark; the connector for the stream, checked again by Flink |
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
- **Data written before this protection existed**, including in backups and in old Iceberg table versions, which keep their
  files until `maintain` expires them.
- **New source columns** with personal data, until they are added to `PiiField.java`.

### Changing a key

There is no in-place key change yet. Everything derived from Oracle can be rebuilt: stop the jobs, empty Kafka, the
Iceberg bronze tables and the MySQL layers, set the new keys, then run a full batch and a new connector snapshot. To keep old bronze history readable,
keep the old encryption key. `v1` in the stored text leaves room for a later format that supports several keys.

## Before production

This is a working development stack, not a hardened one. Still needed:

- **Security.** Add TLS on every connection, per-role access, and a secret manager in place of `.env`. Decide whether
  names, birth dates and addresses need the same protection as national IDs, phones and emails.
- **Availability.** Kafka and Flink run as single nodes. Use replicated Kafka and Flink high availability. Without Flink HA,
  losing the job manager also loses window and velocity state, and the counts for that minute can be too low.
- **Oracle.** Have a DBA approve archive logging, supplemental logging and the CDC account. Archive logs must outlive the
  longest Debezium outage; otherwise a new snapshot is needed.
- **Storage.** Bronze is on a local volume. For S3-compatible storage, set `ICEBERG_WAREHOUSE` to an `s3://` address, add
  `iceberg-aws-bundle` to both jobs, and set `io-impl` and the S3 endpoint in `BronzeTables.Config`. Not tested here.
- **Retention.** Decide how long bronze is kept and delete older days. Every full batch adds a complete copy.
- **Rules.** The fraud limits and matching rules are examples. The amount limit ignores currency.
- **Operations.** Add a scheduler (cron, Airflow) for the batch and the daily `maintain`, and alerts on `ops.batch_runs` failures, Kafka lag and
  rejection counts.
