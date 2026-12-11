# Big Data project – Disruptions on our daily commute

## Authors
MINET Linda, SIDROT Paul (ECE ING4 Data & AI, Group 1)

## Prerequisites
Onyxia account with VSCode-PySpark, Polaris (Iceberg REST catalog) and Trino deployed from `k8s/` (see `k8s/README.md`); Python 3 with a `.venv` containing PySpark 4.1.1, `trino` and `duckdb`; AWS CLI (preconfigured on Onyxia); Apache Hop 2.20 for orchestration (optional, see `src/hop/README.md`).

## Dataset
- **Name:** Traffic incident history (`historique_incidents.csv`), RATPstatus.fr, built from Île-de-France Mobilités open data (PRIM)
- **URL:** https://ratpstatus.fr/export/ · **License:** Open Database License (ODbL) · **Downloaded:** 2026-12-08
- **Size:** full export 80 MB (135,799 rows); raw data used: extract of **3.68 MB** (6,859 rows), RER A, RER B and Metro 6, 2025-12-01 to 2026-11-30

## Problem statement
Over one year, what share of our school mornings was affected by a disruption on our commute, and for how long in total was our commute window disrupted? Linda travels from Houilles (RER A, then Metro 6 from Charles de Gaulle-Étoile) and Paul from Sceaux (RER B, then Metro 6 from Denfert-Rochereau), both to Bir-Hakeim.

## S3 paths
- **Raw (bronze):** `s3://user-l-minet-ece/bigdata_project/raw/`
- **Silver:** Iceberg table `silver.commute_events` (Polaris catalog `user-l-minet-ece`), `s3://user-l-minet-ece/warehouse/silver/commute_events/`
- **Gold:** Iceberg tables `gold.commute_daily` and `gold.commute_summary` (Trino catalog `lakehouse`), `s3://user-l-minet-ece/warehouse/gold/`

## Reproduction
In a VSCode-PySpark terminal on Onyxia, in the namespace where Polaris and Trino run:
```bash
git clone https://github.com/LindaMinet/bigdata_project.git && cd bigdata_project
python3 -m venv .venv && .venv/bin/pip install pyspark==4.1.1 trino duckdb
mkdir -p data && wget -O data/historique_incidents.csv https://ratpstatus.fr/export/historique_incidents.csv
export POLARIS_CREDENTIAL="$(kubectl get secret trino-polaris-oauth -o jsonpath='{.data.POLARIS_DEV_CREDENTIAL}' | base64 -d)"
.venv/bin/python src/00_extract.py                                 # raw extract
bash src/01_upload_raw.sh                                          # bronze on S3
env -u SPARK_HOME -u PYTHONPATH .venv/bin/python src/02_silver.py  # silver (PySpark 4.1.1, not the service's Spark 4.3)
.venv/bin/python src/03_gold.py                                    # gold (Trino)
.venv/bin/python src/04_verify_duckdb.py                           # independent check (DuckDB)
```
The same steps run in order with the Hop workflow `src/hop/commute_pipeline.hwf` (`src/hop/README.md`). Every step can be rerun: silver and gold tables are created or replaced.

**Restart:** if step 02 or 03 fails with a 403 error or "Failed to load table", the temporary S3 keys used by Polaris have expired. Export fresh Onyxia S3 keys, renew the `polaris-s3` secret and restart Polaris and Trino with the commands in `k8s/README.md` (`kubectl patch secret`, then `kubectl scale ... --replicas=0` and `--replicas=1`), re-export `POLARIS_CREDENTIAL` and rerun from the failed step.
