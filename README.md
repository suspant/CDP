# CDP: core banking data platform

Moves core banking data from **Oracle** through bronze, silver, master data and gold layers, in two ways. Bronze, the raw
history, is in **Apache Iceberg** tables; silver, master data and gold are in **MySQL**.

- **Batch:** Spark with Scala
- **Real time:** Debezium, Kafka and Flink

[docs/architecture.md](docs/architecture.md) explains how a data lake, a lakehouse and master data differ, how each maps
to this project, and what is still needed for production.

## Run it

Needs Docker with about 8 GB of memory, JDK 17 or 21, and Maven.

```bash
cp .env.example .env                              # set REGISTRY=mirror.gcr.io if Docker Hub limits you
for k in PII_ENCRYPTION_KEY PII_HASH_KEY; do echo "$k=$(openssl rand -base64 32)" >> .env; done   # once only
mvn package                                       # builds and runs the unit tests
docker compose up -d --build                      # the first start takes a few minutes
scripts/register-cdc.sh                           # starts reading the Oracle redo log; repeat if Connect is still starting

docker compose run --rm spark-batch full          # first load
docker compose run --rm spark-batch incremental   # every later run
docker compose run --rm spark-batch maintain      # daily: merges small bronze files; safe while the jobs run
scripts/e2e-test.sh                               # optional: end-to-end test, local stack only
```

Flink restarts itself a few times until the connector has created the Kafka topics. Its console is at
http://localhost:8081.

Look at the results:

```bash
docker compose exec mysql mysql -uetl -p
```
```sql
SELECT * FROM gold.customer_360;
SELECT * FROM mdm.customer_xref;            -- which source customers were merged
SELECT * FROM mdm.steward_review;           -- unclear matches for a person to decide
SELECT * FROM silver.rejected_records;      -- bad rows and why
SELECT * FROM gold.rt_fraud_alerts;         -- live, from Flink
```

Bronze is not in MySQL. Query it with Spark SQL:

```bash
docker compose run --rm spark-batch query "SELECT * FROM lake.bronze.cdc_raw LIMIT 10" 2>/dev/null     # every change
docker compose run --rm spark-batch query "SELECT * FROM lake.bronze.batch_raw LIMIT 10" 2>/dev/null   # every batch run
```

New changes appear in `cdc_raw` at each Flink checkpoint, every 10 seconds.

`docker compose stop` pauses the stack and keeps its data. The Oracle, MySQL and Kafka data live only as long as their
containers, so `docker compose down` loses them. Use `docker compose down -v` to also remove the volumes:
without MySQL, which holds the Iceberg catalog, the bronze files left in the `warehouse` volume are not usable. Do the same
when you upgrade a stack from before bronze moved to Iceberg, because MySQL runs its setup scripts only once.

## Personal data

National IDs, phones and emails are encrypted before they reach Kafka, Iceberg or MySQL, matched by a keyed hash, and shown
masked in `gold`. [docs/architecture.md](docs/architecture.md#personal-data) says how, and what is still plain text.

**Keep both keys safe.** If `PII_ENCRYPTION_KEY` is lost, the stored values cannot be read again. Changing either key on a
stack that already holds data stops the jobs or breaks matching; see *Changing a key* in the same document.

Authorised staff who have the keys can read a value or find a customer. Type or paste the value, then press Ctrl-D:

```bash
pii() { docker compose run --rm -T --entrypoint java spark-batch -cp /app/batch.jar com.corebank.common.PiiTool "$@"; }
pii decrypt PHONE        # enc:v1:...  ->  +15550100101
pii hash PHONE           # +1 555-010-0101  ->  the value to search for in phone_hash
```

A stack created before this protection holds plain text in Kafka, bronze and MySQL. Recreate it with `docker compose down -v`.

## Layout

| Path | Content |
|---|---|
| `common/` | Bronze table definitions, cleaning rules, encryption and silver upserts shared by both paths (Java) |
| `batch/` | Spark job: extract, bronze, silver, customer matching, gold, bronze maintenance (Scala) |
| `streaming/` | Flink job: bronze, silver, one-minute activity, fraud rules (Java) |
| `connect/` | Encrypts personal columns inside the Debezium connector (Java) |
| `infra/` | Oracle schema and sample data, MySQL layers, Debezium connector |
| `scripts/` | Connector registration and end-to-end test |

## Settings

| Variable | Default | Used by |
|---|---|---|
| `PII_ENCRYPTION_KEY` | none, required | Connector, Flink and Spark: 32 bytes in base64 |
| `PII_HASH_KEY` | none, required | Flink and Spark: 32 bytes in base64, different from the first |
| `DEFAULT_COUNTRY_CODE` | `1` | Both: country for phone numbers without one. Set the same value for both |
| `OVERLAP_MINUTES` | `60` | Batch: how far before the watermark to re-read |
| `ICEBERG_WAREHOUSE` | `file:///warehouse` | Both: where bronze files are stored |
| `BRONZE_KEEP_VERSIONS_DAYS` | `7` | Batch `maintain`: how long old table versions stay readable |
| `FRAUD_AMOUNT_LIMIT` | `10000` | Flink: high-amount alert |
| `FRAUD_MAX_PER_MINUTE` | `5` | Flink: alert above this many transactions per account per minute |

The two keys come from `.env`. Set the others in the `environment` blocks of `docker-compose.yml`. On a Spark cluster, the
executors need the keys and `DEFAULT_COUNTRY_CODE` too.

**Using your own core banking tables:** change the column lists in `SourceTables.scala`, the rules in `SilverTable.java`,
the tables in `infra/mysql/01_layers.sql`, and `table.include.list` in `infra/connect/oracle-cdc.json`.
