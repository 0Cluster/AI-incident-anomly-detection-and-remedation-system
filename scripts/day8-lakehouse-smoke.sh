#!/usr/bin/env bash
# Day 8 bounded Iceberg smoke. This starts only MinIO and the REST catalog by
# default so a memory-constrained host can run the local Flink MiniCluster
# without the Trino coordinator competing for heap.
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
case "$MINIO_ROOT_USER" in
  replace-with-*)
    echo "BLOCKED: replace MINIO_ROOT_USER in .env" >&2
    exit 2
    ;;
esac
case "$MINIO_ROOT_PASSWORD" in
  replace-with-*)
    echo "BLOCKED: replace MINIO_ROOT_PASSWORD in .env" >&2
    exit 2
    ;;
esac

export DETECTION_LAKEHOUSE_CATALOG_NAME="${DETECTION_LAKEHOUSE_CATALOG_NAME:-lakehouse}"
export DETECTION_LAKEHOUSE_CATALOG_URI="http://127.0.0.1:8181"
export DETECTION_LAKEHOUSE_WAREHOUSE="${DETECTION_LAKEHOUSE_WAREHOUSE:-s3://lakehouse/warehouse}"
export DETECTION_LAKEHOUSE_NAMESPACE="${DETECTION_LAKEHOUSE_NAMESPACE:-lakehouse}"
export DETECTION_LAKEHOUSE_TABLE="${DAY8_TABLE:-${DETECTION_LAKEHOUSE_TABLE:-events_summary}}"
export DETECTION_LAKEHOUSE_S3_ENDPOINT="http://127.0.0.1:9000"
export DETECTION_LAKEHOUSE_S3_REGION="${MINIO_REGION:-us-east-1}"
export DETECTION_LAKEHOUSE_S3_PATH_STYLE_ACCESS=true
export DETECTION_LAKEHOUSE_WRITE_PARALLELISM="${DETECTION_LAKEHOUSE_WRITE_PARALLELISM:-1}"
# The MinIO root identity is also the local S3 identity. Keeping the smoke
# values derived here avoids a silent mismatch with a copied .env file.
export DETECTION_LAKEHOUSE_S3_ACCESS_KEY="$MINIO_ROOT_USER"
export DETECTION_LAKEHOUSE_S3_SECRET_KEY="$MINIO_ROOT_PASSWORD"

CHECKPOINT_DIR="${DAY8_CHECKPOINT_DIR:-$(mktemp -d /tmp/day8-iceberg-checkpoints.XXXXXX)}"
export DETECTION_CHECKPOINT_STORAGE="file://${CHECKPOINT_DIR}"
SMOKE_LOG="${DAY8_SMOKE_LOG:-/tmp/day8-iceberg-smoke.log}"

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

echo "Starting MinIO and the Iceberg REST catalog..."
docker compose --profile lake up -d minio
wait_healthy capstone-minio 90
docker compose --profile lake run --rm --no-deps minio-init
docker compose --profile lake build iceberg-rest
docker compose --profile lake up -d --no-deps iceberg-rest
wait_healthy capstone-iceberg-rest 120

echo "Building the detection module and running the bounded smoke..."
ADD_OPENS="--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.text=ALL-UNNAMED \
--add-opens=java.base/java.time=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.net=ALL-UNNAMED"

mvn -B -ntp -pl services/detection-engine -am -DskipTests compile
CP_FILE="${ROOT_DIR}/services/detection-engine/target/day8-smoke-classpath.txt"
mvn -B -ntp -q -pl services/detection-engine \
  dependency:build-classpath -Dmdep.includeScope=compile \
  -Dmdep.outputFile="$CP_FILE"
CLASSPATH="${ROOT_DIR}/services/detection-engine/target/classes:$(cat "$CP_FILE")"
set +e
java ${ADD_OPENS} -Xmx1536m -cp "$CLASSPATH" \
  com.platform.detection.lakehouse.LakehouseSmokeJob 2>&1 | tee "$SMOKE_LOG"
java_status="${PIPESTATUS[0]}"
set -e
if (( java_status != 0 )); then
  echo "FAIL: bounded Iceberg smoke failed; see $SMOKE_LOG" >&2
  exit 1
fi

if ! grep -q '^DAY8_SMOKE_SNAPSHOT_ID=' "$SMOKE_LOG"; then
  echo "FAIL: smoke log has no committed snapshot; see $SMOKE_LOG" >&2
  exit 1
fi
checkpoint_id="$(grep '^DAY8_SMOKE_CHECKPOINT_ID=' "$SMOKE_LOG" | tail -1 | cut -d= -f2-)"
if [[ -z "$checkpoint_id" || "$checkpoint_id" == "9223372036854775807" ]]; then
  echo "FAIL: smoke snapshot is not checkpoint-committed (checkpoint ID=${checkpoint_id:-none}); see $SMOKE_LOG" >&2
  exit 1
fi

echo
echo "PASS: bounded Iceberg smoke committed a checkpoint snapshot."
grep '^DAY8_SMOKE_' "$SMOKE_LOG"
echo "Smoke log: $SMOKE_LOG"
echo "Checkpoint storage: $DETECTION_CHECKPOINT_STORAGE"
echo "Now run: scripts/day8-trino-verify.sh"
