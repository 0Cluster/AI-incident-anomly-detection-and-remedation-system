#!/usr/bin/env bash
# Day 8 Trino verification. This starts Trino (and the already-configured
# MinIO/REST catalog) and checks the current table plus one historical snapshot.
# It does not mutate or delete table data.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ ! -f .env ]]; then
  echo "BLOCKED: .env is missing. Copy .env.example and replace the placeholders." >&2
  exit 2
fi
set -a
# shellcheck disable=SC1091
. ./.env
set +a

: "${MINIO_ROOT_USER:?set MINIO_ROOT_USER in .env}"
: "${MINIO_ROOT_PASSWORD:?set MINIO_ROOT_PASSWORD in .env}"
TABLE="${DAY8_TABLE:-${DETECTION_LAKEHOUSE_TABLE:-events_summary}}"
EXPECTED_ROWS="${DAY8_EXPECTED_ROWS:-2}"
EXPECTED_DISTINCT="${DAY8_EXPECTED_DISTINCT:-$EXPECTED_ROWS}"
EXPECTED_TOTAL="${DAY8_EXPECTED_TOTAL:-520}"
EXPECTED_ERRORS="${DAY8_EXPECTED_ERRORS:-520}"
EXPECTED_RULE_ROWS="${DAY8_EXPECTED_RULE_ROWS:-1}"
EXPECTED_HISTORICAL_ROWS="${DAY8_EXPECTED_HISTORICAL_ROWS:-2}"
EXPECTED_HISTORICAL_TOTAL="${DAY8_EXPECTED_HISTORICAL_TOTAL:-520}"
EXPECTED_HISTORICAL_ERRORS="${DAY8_EXPECTED_HISTORICAL_ERRORS:-520}"

if [[ ! "$TABLE" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "BLOCKED: DAY8_TABLE/DETECTION_LAKEHOUSE_TABLE must be a simple Iceberg table identifier" >&2
  exit 2
fi

wait_healthy() {
  local name="$1"
  local timeout_seconds="$2"
  local started now status
  started=$(date +%s)
  while true; do
    status=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$name" 2>/dev/null || true)
    if [[ "$status" == "healthy" ]]; then
      return 0
    fi
    now=$(date +%s)
    if (( now - started >= timeout_seconds )); then
      echo "BLOCKED: $name did not become healthy (state=${status:-missing})" >&2
      docker logs --tail 40 "$name" >&2 || true
      return 1
    fi
    sleep 2
  done
}

trino_sql() {
  docker compose --profile lake exec -T trino \
    trino --server http://127.0.0.1:8080 --catalog iceberg --schema lakehouse \
    --output-format TSV --execute "$1"
}

echo "Starting MinIO, the REST catalog and Trino..."
docker compose --profile lake up -d minio
wait_healthy capstone-minio 90
docker compose --profile lake run --rm --no-deps minio-init
docker compose --profile lake up -d --no-deps iceberg-rest
wait_healthy capstone-iceberg-rest 120
docker compose --profile lake up -d --no-deps trino
wait_healthy capstone-trino 180

# The /v1/info health endpoint can be healthy while Trino is still loading
# catalogs. Wait for a real query before asserting table metadata.
echo "Waiting for Trino to accept queries..."
trino_ready=false
for attempt in $(seq 1 60); do
  if docker compose --profile lake exec -T trino \
      trino --server http://127.0.0.1:8080 --catalog iceberg --schema lakehouse \
      --output-format TSV --execute "SELECT 1" >/dev/null 2>&1; then
    trino_ready=true
    break
  fi
  sleep 2
done
if [[ "$trino_ready" != "true" ]]; then
  echo "BLOCKED: Trino did not accept a query within 120 seconds" >&2
  docker logs --tail 40 capstone-trino >&2 || true
  exit 2
fi

echo "Checking catalog snapshots..."
snapshots="$(trino_sql "SELECT snapshot_id, operation, coalesce(element_at(summary, 'flink.max-committed-checkpoint-id'), '') FROM iceberg.lakehouse.\"${TABLE}\$snapshots\" ORDER BY committed_at")"
snapshot_count="$(printf '%s\n' "$snapshots" | awk 'NF {count++} END {print count + 0}')"
if (( snapshot_count < 1 )); then
  echo "FAIL: no committed snapshots for iceberg.lakehouse.${TABLE}" >&2
  exit 1
fi
if printf '%s\n' "$snapshots" | awk 'NF && $2 != "append" {bad=1} END {exit bad ? 1 : 0}'; then
  echo "PASS: $snapshot_count snapshot(s), all append operations"
else
  echo "FAIL: found a snapshot with a non-append operation" >&2
  exit 1
fi
latest_snapshot_id="$(printf '%s\n' "$snapshots" | awk 'NF {id=$1} END {print id}')"
latest_checkpoint="$(printf '%s\n' "$snapshots" | awk -F '\t' 'NF {checkpoint=$3} END {print checkpoint}')"
historical_snapshot_id="$(printf '%s\n' "$snapshots" | awk 'NF {print $1; exit}')"
if [[ -n "$latest_checkpoint" && "$latest_checkpoint" != "9223372036854775807" ]]; then
  echo "PASS: latest snapshot $latest_snapshot_id was committed by Flink checkpoint $latest_checkpoint"
else
  echo "FAIL: latest snapshot $latest_snapshot_id has no real Flink checkpoint ID (got ${latest_checkpoint:-none})" >&2
  exit 1
fi
echo "Historical snapshot ID: $historical_snapshot_id"

echo "Checking current files..."
files="$(trino_sql "SELECT count(*), coalesce(sum(record_count), 0) FROM iceberg.lakehouse.\"${TABLE}\$files\"")"
file_count="$(printf '%s\n' "$files" | awk -F '\t' 'NF {print $1}')"
file_records="$(printf '%s\n' "$files" | awk -F '\t' 'NF {print $2}')"
if (( file_count >= 1 && file_records >= 1 )); then
  echo "PASS: $file_count data file(s), $file_records records tracked by the current snapshot"
else
  echo "FAIL: current snapshot has no data files or records" >&2
  exit 1
fi

echo "Checking current row counts and aggregates..."
current="$(trino_sql "SELECT count(*), count(DISTINCT alert_id), coalesce(sum(total_count), 0), coalesce(sum(error_count), 0) FROM iceberg.lakehouse.${TABLE}")"
read -r row_count distinct_alerts sum_total sum_errors <<< "$current"
if [[ "$row_count" == "$EXPECTED_ROWS" \
      && "$distinct_alerts" == "$EXPECTED_DISTINCT" \
      && "$sum_total" == "$EXPECTED_TOTAL" \
      && "$sum_errors" == "$EXPECTED_ERRORS" ]]; then
  echo "PASS: current rows=$row_count distinct_alerts=$distinct_alerts total_count=$sum_total error_count=$sum_errors"
else
  echo "FAIL: current rows=$row_count distinct_alerts=$distinct_alerts total_count=$sum_total error_count=$sum_errors; expected $EXPECTED_ROWS/$EXPECTED_DISTINCT/$EXPECTED_TOTAL/$EXPECTED_ERRORS" >&2
  echo "Set DAY8_EXPECTED_ROWS/DAY8_EXPECTED_DISTINCT/DAY8_EXPECTED_TOTAL/DAY8_EXPECTED_ERRORS for an append-only repeat run." >&2
  exit 1
fi
if (( file_records == row_count )); then
  echo "PASS: file record_count sum=$file_records matches current rows=$row_count"
else
  echo "FAIL: file record_count sum=$file_records does not match current rows=$row_count" >&2
  exit 1
fi

echo "Checking per-rule fixture aggregates..."
rules="$(trino_sql "SELECT count_if(rule_id = 'ERROR_RATIO'), count_if(rule_id = 'ERROR_RATE'), min(total_count), max(total_count), min(error_count), max(error_count), min(error_ratio), max(error_ratio), min(errors_per_minute), max(errors_per_minute) FROM iceberg.lakehouse.${TABLE}")"
read -r ratio_rows rate_rows min_total max_total min_errors max_errors min_ratio max_ratio min_rate max_rate <<< "$rules"
if [[ "$ratio_rows" == "$EXPECTED_RULE_ROWS" && "$rate_rows" == "$EXPECTED_RULE_ROWS" \
      && "$min_total" == "260" && "$max_total" == "260" \
      && "$min_errors" == "260" && "$max_errors" == "260" \
      && "$min_ratio" == "1.0" && "$max_ratio" == "1.0" \
      && "$min_rate" == "52.0" && "$max_rate" == "52.0" ]]; then
  echo "PASS: ERROR_RATIO=$ratio_rows ERROR_RATE=$rate_rows total=260 errors=260 ratio=1.0 rate=52.0"
else
  echo "FAIL: per-rule aggregate mismatch: $rules; expected $EXPECTED_RULE_ROWS row(s) per rule" >&2
  exit 1
fi

echo "Checking historical read pinned to snapshot $historical_snapshot_id..."
historical="$(trino_sql "SELECT count(*), coalesce(sum(total_count), 0), coalesce(sum(error_count), 0) FROM iceberg.lakehouse.${TABLE} FOR VERSION AS OF ${historical_snapshot_id}")"
read -r hist_rows hist_total hist_errors <<< "$historical"
if [[ "$hist_rows" == "$EXPECTED_HISTORICAL_ROWS" \
      && "$hist_total" == "$EXPECTED_HISTORICAL_TOTAL" \
      && "$hist_errors" == "$EXPECTED_HISTORICAL_ERRORS" ]]; then
  echo "PASS: historical rows=$hist_rows total_count=$hist_total error_count=$hist_errors"
else
  echo "FAIL: historical rows=$hist_rows total_count=$hist_total error_count=$hist_errors; expected $EXPECTED_HISTORICAL_ROWS/$EXPECTED_HISTORICAL_TOTAL/$EXPECTED_HISTORICAL_ERRORS" >&2
  exit 1
fi

echo
echo "PASS: Day 8 Iceberg snapshot and historical verification"
echo "TABLE=iceberg.lakehouse.${TABLE}"
echo "LATEST_SNAPSHOT_ID=${latest_snapshot_id}"
echo "LATEST_CHECKPOINT_ID=${latest_checkpoint}"
echo "HISTORICAL_SNAPSHOT_ID=${historical_snapshot_id}"
