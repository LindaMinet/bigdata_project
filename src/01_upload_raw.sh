#!/usr/bin/env bash
# Upload the raw extract to S3 (bronze layer)
set -euo pipefail

BUCKET="${BUCKET:-user-l-minet-ece}"
FILE="data/historique_incidents_rerA_rerB_m6_2025-12_2026-11.csv"

aws s3 cp "$FILE" "s3://$BUCKET/bigdata_project/raw/"
aws s3 ls --human-readable "s3://$BUCKET/bigdata_project/raw/"