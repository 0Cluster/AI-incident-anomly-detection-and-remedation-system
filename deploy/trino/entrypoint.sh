#!/bin/sh
set -eu

: "${ICEBERG_CATALOG_URI:?set ICEBERG_CATALOG_URI}"
: "${ICEBERG_REST_WAREHOUSE:?set ICEBERG_REST_WAREHOUSE}"
: "${MINIO_ENDPOINT:?set MINIO_ENDPOINT}"
: "${MINIO_ROOT_USER:?set MINIO_ROOT_USER}"
: "${MINIO_ROOT_PASSWORD:?set MINIO_ROOT_PASSWORD}"
: "${MINIO_REGION:=us-east-1}"

cat > /etc/trino/catalog/iceberg.properties <<EOF
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=${ICEBERG_CATALOG_URI}
iceberg.rest-catalog.warehouse=${ICEBERG_REST_WAREHOUSE}
iceberg.rest-catalog.security=NONE
iceberg.rest-catalog.vended-credentials-enabled=false
fs.native-s3.enabled=true
s3.endpoint=${MINIO_ENDPOINT}
s3.path-style-access=true
s3.region=${MINIO_REGION}
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
EOF
chmod 600 /etc/trino/catalog/iceberg.properties

exec /usr/lib/trino/bin/run-trino
