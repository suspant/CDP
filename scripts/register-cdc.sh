#!/bin/bash
# Creates or updates the Debezium Oracle connector. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."
curl -sS --fail-with-body --noproxy '*' -X PUT -H 'Content-Type: application/json' \
  --data @infra/connect/oracle-cdc.json http://localhost:8083/connectors/oracle-corebank/config
echo
