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

## Layout

| Path | Content |
|---|---|
| `common/` | Bronze table definitions, cleaning rules and silver upserts shared by both paths (Java) |
| `batch/` | Spark job: extract, bronze, silver, customer matching, gold, bronze maintenance (Scala) |
| `streaming/` | Flink job: bronze, silver, one-minute activity, fraud rules (Java) |
| `infra/` | Oracle schema and sample data, MySQL layers, Debezium connector |
| `scripts/` | Connector registration and end-to-end test |

## Settings

| Variable | Default | Used by |
|---|---|---|
| `DEFAULT_COUNTRY_CODE` | `1` | Both: country for phone numbers without one. Set the same value for both |
| `OVERLAP_MINUTES` | `60` | Batch: how far before the watermark to re-read |
| `ICEBERG_WAREHOUSE` | `file:///warehouse` | Both: where bronze files are stored |
| `BRONZE_KEEP_VERSIONS_DAYS` | `7` | Batch `maintain`: how long old table versions stay readable |
| `FRAUD_AMOUNT_LIMIT` | `10000` | Flink: high-amount alert |
| `FRAUD_MAX_PER_MINUTE` | `5` | Flink: alert above this many transactions per account per minute |

Set these in the `environment` blocks of `docker-compose.yml`.

**Using your own core banking tables:** change the column lists in `SourceTables.scala`, the rules in `SilverTable.java`,
the tables in `infra/mysql/01_layers.sql`, and `table.include.list` in `infra/connect/oracle-cdc.json`.
