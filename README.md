# Big Data project – Disruptions on our daily commute

## Authors
- MINET Linda
- SIDROT Paul

## Prerequisites
- An Onyxia account with the services VSCode-PySpark, Polaris (Iceberg REST catalog) and Trino;
- Python 3 with a virtual environment `.venv` containing PySpark 4.1.1, `trino` and `duckdb`;
- AWS CLI (preconfigured on Onyxia) to access S3;
- Apache Hop for orchestration.

## Dataset
- **Name:** Traffic incident history (`historique_incidents.csv`)
- **URL:** https://ratpstatus.fr/export/ (history built from Île-de-France Mobilités open data, PRIM)
- **License:** Open Database License (ODbL)
- **Download date:** 2026-12-08
- **Size:** full export 80 MB (135,799 rows, all lines in Île-de-France). Raw data used in this project: an extract of 3.68 MB (6,859 rows) keeping only RER A, RER B and Metro 6 from 2025-12-01 to 2026-11-30.

## Problem statement
Over one year, what share of our school mornings was affected by a disruption on our commute, and for how long in total was our commute window disrupted? Linda travels from Houilles (RER A, then Metro 6 from Charles de Gaulle-Étoile) and Paul from Sceaux (RER B, then Metro 6 from Denfert-Rochereau), both to Bir-Hakeim.

## S3 paths
- **Bucket:** `user-l-minet-ece`
- **Raw data (bronze):** `s3://user-l-minet-ece/bigdata_project/raw/`
- **Processed data (silver):** Iceberg table `polaris.silver.commute_events` (Polaris catalog `user-l-minet-ece`), files in `s3://user-l-minet-ece/warehouse/silver/commute_events/`
- **Processed data (gold):** Iceberg tables `polaris.gold.commute_daily` and `polaris.gold.commute_summary` (queried in Trino as `lakehouse.gold.*`), files in `s3://user-l-minet-ece/warehouse/gold/`

## Reproduction
All commands run in a VSCode-PySpark terminal on Onyxia, in the namespace where Polaris and Trino are deployed (Helm charts and install in `k8s/README.md`).

1. Clone the repository, create the environment and download the source export:
   ```bash
   git clone https://github.com/LindaMinet/bigdata_project.git && cd bigdata_project
   python3 -m venv .venv && .venv/bin/pip install pyspark==4.1.1 trino duckdb
   mkdir -p data && wget -O data/historique_incidents.csv https://ratpstatus.fr/export/historique_incidents.csv
   export POLARIS_CREDENTIAL="$(kubectl get secret trino-polaris-oauth -o jsonpath='{.data.POLARIS_DEV_CREDENTIAL}' | base64 -d)"
   ```
2. Run the whole pipeline with Apache Hop (install and import: `hop/README.md`). The workflow stops with a message at the first failing step:
   ```bash
   HOP_OPTIONS=-Xmx512m ~/hop/hop-run.sh -j bigdata_project -r local -f "$PWD/hop/commute_pipeline.hwf" -p PROJECT_DIR="$PWD"
   ```
3. Or run the scripts one by one:
   ```bash
   .venv/bin/python src/00_extract.py                                 # raw extract (3.68 MB)
   bash src/01_upload_raw.sh                                          # bronze on S3
   env -u SPARK_HOME -u PYTHONPATH .venv/bin/python src/02_silver.py  # silver, Iceberg table via Polaris
   .venv/bin/python src/03_gold.py                                    # gold tables in Trino
   .venv/bin/python src/04_verify_duckdb.py                           # independent check with DuckDB
   ```
   `env -u SPARK_HOME -u PYTHONPATH` makes step 02 use PySpark 4.1.1 from `.venv` instead of the service's Spark 4.3, which is incompatible with Iceberg. Every step can be rerun: silver and gold tables are created or replaced.

### Restart procedure
If step 02 fails with a 403 error on the Iceberg commit, the temporary S3 keys stored for Polaris have expired.

1. With fresh Onyxia S3 keys exported in the terminal, renew the secret:
   ```bash
   kubectl patch secret polaris-s3 --type merge -p "{\"stringData\":{\"AWS_ACCESS_KEY_ID\":\"$AWS_ACCESS_KEY_ID\",\"AWS_SECRET_ACCESS_KEY\":\"$AWS_SECRET_ACCESS_KEY\",\"AWS_SESSION_TOKEN\":\"$AWS_SESSION_TOKEN\"}}"
   ```
2. Restart Polaris and Trino so that they read it (`kubectl rollout restart` is blocked by the namespace quota):
   ```bash
   kubectl scale deployment polaris trino-coordinator --replicas=0
   kubectl scale deployment polaris trino-coordinator --replicas=1
   kubectl wait --for=condition=available deployment polaris trino-coordinator --timeout=300s
   ```
3. Re-export `POLARIS_CREDENTIAL` (step 1) and rerun the pipeline from the failed step.
