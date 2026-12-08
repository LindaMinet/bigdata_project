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
Over one year, what share of our school mornings was affected by a disruption on our commute, and how much time did we lose in total? Linda travels from Houilles (RER A, then Metro 6 from Charles de Gaulle-Étoile) and Paul from Sceaux (RER B, then Metro 6 from Denfert-Rochereau), both to Bir-Hakeim.

## S3 paths
- **Bucket:** `user-l-minet-ece`
- **Raw data (bronze):** `s3://user-l-minet-ece/bigdata_project/raw/`
- **Processed data (silver):** Iceberg table `polaris.silver.commute_events` (Polaris catalog `user-l-minet-ece`), files in `s3://user-l-minet-ece/warehouse/silver/commute_events/`
- **Processed data (gold):** Iceberg tables `polaris.gold.commute_daily` and `polaris.gold.commute_summary` (queried in Trino as `lakehouse.gold.*`), files in `s3://user-l-minet-ece/warehouse/gold/`

## Reproduction
*To be completed.*
