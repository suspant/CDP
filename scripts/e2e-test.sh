#!/bin/bash
# End-to-end test against the running local stack. Changes Oracle, then checks what arrives in Iceberg and MySQL.
# It adds test rows, publishes one corrupt Kafka message and restarts Flink: never run it on a shared system.
set -uo pipefail
cd "$(dirname "$0")/.."
source .env
FAILED=0
ora() { { echo "WHENEVER SQLERROR EXIT FAILURE"; echo "SET FEEDBACK OFF HEADING OFF PAGESIZE 0"; cat; } |
  docker compose exec -T oracle sqlplus -s "core/$ORACLE_CORE_PASSWORD@localhost/FREEPDB1"; }
my() { docker compose exec -T -e MYSQL_PWD="$MYSQL_ETL_PASSWORD" mysql mysql -uetl -N -B -e "$1"; }
check() { # name, expected, sql, seconds to wait
  local got; for ((i = 0; i <= ${4:-0}; i++)); do got=$(my "$3"); [ "$got" = "$2" ] && break; sleep 1; done
  if [ "$got" = "$2" ]; then echo "PASS  $1"; else echo "FAIL  $1: expected [$2], got [$got]"; FAILED=1; fi; }
spark() { docker compose run --rm -T spark-batch "$@" 2>/tmp/corebank-spark.log; }
bronze_check() { # name, expected, sql; each try starts Spark, so allow a few for the next checkpoint
  local got; for i in 1 2 3; do got=$(spark query "$3" | tail -1); [ "$got" = "$2" ] && break; sleep 5; done
  if [ "$got" = "$2" ]; then echo "PASS  $1"; else echo "FAIL  $1: expected [$2], got [$got]"; FAILED=1; fi; }
batch() { docker compose run --rm -T spark-batch "$1" >/tmp/corebank-batch.log 2>&1 || { echo "FAIL  $1 batch"; tail -20 /tmp/corebank-batch.log; return 1; }; }

ID=$(($(date +%s) * 1000)); CH="E2E$(date +%s)"
CORRUPT="SELECT COUNT(*) FROM silver.rejected_records WHERE source_table='CUSTOMERS' AND source_pk LIKE '%:%'"
CORRUPT_BEFORE=$(my "$CORRUPT")
echo "== Real time: inserts, update, delete, corrupt message"
ora <<SQL
INSERT INTO customers (customer_id, full_name, national_id, phone, email, city) VALUES ($((ID / 1000)), 'e2e person', 'E2E-$ID', '+1 $((ID / 1000))', 'Person$ID@Example.com', 'northport');
INSERT INTO customers (customer_id, full_name, city) VALUES ($((ID / 1000 + 1)), 'e2e leaver', 'northport');
COMMIT;
BEGIN
  FOR i IN 1..7 LOOP
    INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status)
    VALUES ($ID + i, 5003, 'C', 10, 'USD', '$CH', SYS_EXTRACT_UTC(SYSTIMESTAMP), 'POSTED');
    COMMIT;
  END LOOP;
  INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status)
  VALUES ($ID + 8, 5005, 'D', 25000.75, 'USD', '$CH', SYS_EXTRACT_UTC(SYSTIMESTAMP), 'POSTED');
  COMMIT;
END;
/
-- two updates in one commit: the second must win
UPDATE customers SET city = 'first' WHERE customer_id = $((ID / 1000));
UPDATE customers SET city = 'second' WHERE customer_id = $((ID / 1000));
COMMIT;
DELETE FROM customers WHERE customer_id = $((ID / 1000 + 1));
COMMIT;
SQL
echo "{corrupt $ID" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic corebank.CORE.CUSTOMERS
check "transactions reach silver" 8 "SELECT COUNT(*) FROM silver.transactions WHERE channel='$CH'" 40
check "last update in a commit wins" Second "SELECT city FROM silver.customers WHERE customer_id=$((ID / 1000))" 20
check "delete is a soft delete" 1 "SELECT is_deleted FROM silver.customers WHERE customer_id=$((ID / 1000 + 1))" 20
check "one-minute activity adds up" "8	25070.75" "SELECT SUM(txn_count), SUM(total_amount) FROM gold.rt_channel_activity_1m WHERE channel='$CH'" 20
check "high amount alert" 1 "SELECT COUNT(*) FROM gold.rt_fraud_alerts WHERE txn_id=$ID+8 AND rule_name='HIGH_AMOUNT'" 10
check "velocity alerts on the 6th and 7th" 2 "SELECT COUNT(*) FROM gold.rt_fraud_alerts WHERE txn_id IN ($ID+6,$ID+7) AND rule_name='HIGH_VELOCITY'" 10
check "corrupt message is quarantined" 1 "SELECT ($CORRUPT) - $CORRUPT_BEFORE" 10

PROTECTED="SELECT CONCAT_WS(' ', national_id, phone, email, national_id_hash, phone_hash, email_hash, national_id_masked, phone_masked, email_masked)
  FROM silver.customers WHERE customer_id=$((ID / 1000))"
from_stream=$(my "$PROTECTED AND loaded_by='stream'")
[ -n "$from_stream" ] || from_stream="no row written by the stream"

echo "== Flink worker crash while data arrives, and an incremental batch at the same time"
docker compose kill flink-taskmanager >/dev/null 2>&1
ora <<SQL
BEGIN
  FOR i IN 11..60 LOOP
    INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status)
    VALUES ($ID + i, 5001 + MOD(i, 7), 'D', i, 'USD', '${CH}B', SYS_EXTRACT_UTC(SYSTIMESTAMP), 'POSTED');
    COMMIT;
  END LOOP;
END;
/
SQL
batch incremental & BATCH_PID=$!
docker compose up -d flink-taskmanager >/dev/null 2>&1
wait $BATCH_PID || FAILED=1
check "no lost or repeated transactions" "50	1775.00" "SELECT COUNT(*), SUM(amount) FROM silver.transactions WHERE channel='${CH}B'"
check "activity is exact after recovery" "50	1775.00" "SELECT SUM(txn_count), SUM(total_amount) FROM gold.rt_channel_activity_1m WHERE channel='${CH}B'" 60
check "batch did not revive the deleted row" 1 "SELECT is_deleted FROM silver.customers WHERE customer_id=$((ID / 1000 + 1))"
check "new customer is in master data" 1 "SELECT COUNT(*) FROM mdm.customer_golden WHERE golden_id=$((ID / 1000)) AND full_name='E2e Person'"

echo "== Full batch finds a delete that CDC missed"
connector=http://localhost:8083/connectors/oracle-corebank
curl -fsS --noproxy '*' -X PUT $connector/pause; sleep 5
ora <<SQL
DELETE FROM transactions WHERE txn_id = $ID + 1;
COMMIT;
SQL
batch full || FAILED=1
check "marked deleted by batch" "1	batch" "SELECT is_deleted, loaded_by FROM silver.transactions WHERE txn_id=$ID+1"
curl -fsS --noproxy '*' -X PUT $connector/resume
want=$(echo "SELECT COUNT(*)||CHR(9)||TO_CHAR(SUM(amount),'FM999999999990.00') FROM transactions WHERE amount>0 AND txn_type<>'XX';" | ora | tr -d '\r')
check "silver equals Oracle" "$want" "SELECT COUNT(*), SUM(amount) FROM silver.transactions WHERE is_deleted=0" 20

echo "== Personal data is protected"
check "batch and stream write the same protected values" "$from_stream" "$PROTECTED AND loaded_by='batch'"
count() { grep -acE "$1" "$2"; }
same() { if [ "$2" = "$3" ]; then echo "PASS  $1"; else echo "FAIL  $1: expected [$2], got [$3]"; FAILED=1; fi; }
# Values of this run and of the sample data, as typed in Oracle and as cleaned. Masked emails keep their domain.
PLAIN="E2E-?$ID|\\+1 ?$((ID / 1000))|[Pp]erson$ID|corrupt $ID|NID-?100|nid-?100|555-010|5550100|[Aa]sha@|bikash@|family@"
DUMP=$(mktemp); trap 'rm -f "$DUMP"' EXIT
docker compose exec -T -e MYSQL_PWD="$MYSQL_ETL_PASSWORD" mysql mysqldump -uetl --single-transaction --no-tablespaces \
  --set-gtid-purged=OFF --databases iceberg_catalog silver mdm gold ops >"$DUMP" || FAILED=1
same "MySQL dump is complete" 1 "$(count '^-- Dump completed' "$DUMP")"
same "no plain values in any MySQL layer" 0 "$(count "$PLAIN" "$DUMP")"
for t in cdc_raw batch_raw; do # read through Spark: the files are compressed, so a text search would miss values
  spark query "SELECT payload FROM lake.bronze.$t" >"$DUMP"
  same "Iceberg $t holds this run's customer, encrypted" yes "$(grep "$((ID / 1000))" "$DUMP" | grep -q '"NATIONAL_ID":"enc:v1:.*"PHONE":"enc:v1:.*"EMAIL":"enc:v1:' && echo yes)"
  same "no plain values in Iceberg $t" 0 "$(count "$PLAIN" "$DUMP")"
done
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic corebank.CORE.CUSTOMERS --from-beginning --timeout-ms 10000 2>/dev/null | grep -v '^{corrupt ' >"$DUMP"
same "Kafka customer events were read" yes "$(grep -q "\"CUSTOMER_ID\":\"$((ID / 1000))\"" "$DUMP" && echo yes)"
same "no plain values in Kafka" 0 "$(count "$PLAIN" "$DUMP")"
pii() { docker compose run --rm -T --entrypoint java spark-batch -cp /app/batch.jar com.corebank.common.PiiTool "$@" 2>/dev/null; }
check "a customer can be found by phone" $((ID / 1000)) "SELECT customer_id FROM silver.customers WHERE phone_hash='$(echo "+1-$((ID / 1000))" | pii hash PHONE)'"
same "an authorised user can decrypt" "person$ID@example.com" "$(my "SELECT email FROM silver.customers WHERE customer_id=$((ID / 1000))" | pii decrypt EMAIL)"

echo "== Bronze in Iceberg: Flink loses all its state, then Kafka is read again from the start"
CDC=lake.bronze.cdc_raw
ONCE="SELECT COUNT(*) = COUNT(DISTINCT topic, kafka_partition, kafka_offset) FROM $CDC"
flink_txns="SELECT COUNT(*), COUNT(DISTINCT get_json_object(payload, '\$.after.TXN_ID')) FROM $CDC WHERE source_table='TRANSACTIONS' AND op='c' AND payload LIKE"
bronze_check "stream rows are in bronze once, despite the worker crash" "50	50" "$flink_txns '%${CH}B%'"
bronze_check "corrupt messages are kept, encrypted" true "SELECT COUNT(*) > 0 AND COUNT(*) = COUNT_IF(payload LIKE '\"enc:v1:%') FROM $CDC WHERE op='?'"
docker compose kill flink-jobmanager flink-taskmanager >/dev/null 2>&1
ora <<SQL
BEGIN
  FOR i IN 71..90 LOOP
    INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status)
    VALUES ($ID + i, 5003, 'C', 1, 'USD', '${CH}C', SYS_EXTRACT_UTC(SYSTIMESTAMP), 'POSTED');
    COMMIT;
  END LOOP;
END;
/
SQL
sleep 5 # the group must be empty before its offsets can be moved
for i in $(seq 20); do
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --group corebank-flink --reset-offsets --to-earliest --all-topics --execute >/tmp/corebank-reset.log 2>&1 &&
    ! grep -q Error /tmp/corebank-reset.log && break; sleep 3; done
docker compose up -d flink-jobmanager flink-taskmanager >/dev/null 2>&1
check "new rows arrive after the replay" "20	20.00" "SELECT COUNT(*), SUM(amount) FROM silver.transactions WHERE channel='${CH}C'" 90
bronze_check "the replay adds only the new rows to bronze" "20	20" "$flink_txns '%${CH}C%'"
bronze_check "no Kafka message is in bronze twice" true "$ONCE"
bronze_check "each batch run holds a row once" true "SELECT COUNT(*) = COUNT(DISTINCT batch_id, source_table, source_pk) FROM lake.bronze.batch_raw"
before=$(spark query "SELECT COUNT(*) FROM $CDC" | tail -1)
spark maintain | grep '^\[maintain\]' || { echo "FAIL  maintenance"; FAILED=1; }
bronze_check "maintenance keeps every row" "$before" "SELECT COUNT(*) FROM $CDC"
[ $FAILED = 0 ] && echo "ALL PASSED" || { echo "SOME CHECKS FAILED"; exit 1; }
