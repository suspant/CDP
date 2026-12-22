#!/bin/bash
set -euo pipefail
mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
CREATE USER 'etl'@'%' IDENTIFIED BY '$MYSQL_ETL_PASSWORD';
$(for db in iceberg_catalog silver mdm gold ops; do
  echo "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP ON $db.* TO 'etl'@'%';"
done)
SQL
