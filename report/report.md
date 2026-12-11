---
title: "Disruptions on our daily commute: one year of RER and Metro incidents"
author: "Linda MINET, Paul SIDROT (ING4 Data & AI, Group 1)"
date: "Big Data Frameworks final project, December 2026"
header-includes: |
  \usepackage{float}
  \floatplacement{figure}{H}
---

Repository: <https://github.com/LindaMinet/bigdata_project>

## 1. Question and dataset

Both of our commutes end on Metro 6 at Bir-Hakeim after a first leg on the RER. Linda comes from Houilles on RER A and changes at Charles de Gaulle-Étoile. Paul comes from Sceaux on RER B and changes at Denfert-Rochereau. Our question is: over one year, from 1 December 2025 to 30 November 2026, what share of our school mornings had an incident in progress on our route, and for how long in total was our commute window disrupted? A school morning is any weekday (261 days), and the window runs from 07:30 to 08:30, Paris time. We chose this question because it concerns our own daily life and because the answer can be checked against what is announced to passengers.

The data is the incident history published by RATPstatus.fr (`historique_incidents.csv`, <https://ratpstatus.fr/export/>), built from the Île-de-France Mobilités open data (PRIM) and released under the Open Database License. We downloaded it on 8 December 2026: 80 MB, 135,799 rows and 20 columns separated by `;`, covering all lines. Each row is one event of an incident: line, service day, incident id and event index, start and end times, status (`pb` disruption, `bq` interruption, `tx` planned works, `ok` resolved), cause, and the title and message shown to passengers. Our raw extract (`src/00_extract.py`) keeps RER A, RER B and Metro 6 over the twelve months: **6,859 rows and 3.68 MB**, within the 1–5 MB limit (`evidence/01_extraction.png`, `evidence/02_s3_raw.png`).

An incident concerns a segment of a trip when it is on the segment's line and its text names one of the segment's stations, or states that the whole line is affected (`src/config.py`). The *hours disrupted* count the minutes of the window during which such an incident was in progress: they measure our exposure to disruption, not the delay we actually suffered.

## 2. Processing workflow and technical choices

The pipeline follows the medallion architecture seen in class and runs in our Onyxia namespace `user-l-minet-ece` (Figure 1).

![Processing workflow: one script per layer in `src/`; Polaris catalogs the Iceberg tables; DuckDB recomputes the result from the public source; Apache Hop runs steps 00 to 04.](figures/architecture.png){width=90%}

- **Bronze.** `01_upload_raw.sh` copies the extract unchanged to `s3://user-l-minet-ece/bigdata_project/raw/`.
- **Silver.** `02_silver.py` (PySpark 4.1.1) reads the CSV from S3 and writes the Iceberg table `silver.commute_events` (6,859 rows), registered in the Polaris REST catalog. Its schema is: `service_date`, `network`, `line`, `incident_id`, `event_index`, `event_id`, `event_start`, `event_end`, `status_code`, `status`, `cause`, `title`, `message`, `source_duration_min`, `duration_min`, a normalised text `text_norm` (lower case, no accents) and the flags `is_planned_works` and `is_valid_period` (`evidence/03_silver.png`).
- **Gold.** `03_gold.py` sends SQL to Trino, which reads the silver table through the same catalog and writes `gold.commute_daily` (one row per trip, segment and weekday) and `gold.commute_summary`, with `CREATE OR REPLACE TABLE` so the step can be re-run (`evidence/04_gold.png`). Disrupted time is the number of *distinct* minutes of the window covered by at least one incident, so overlapping incidents on a segment are not counted twice:

```sql
SELECT a.trip, a.segment, a.service_date, count(DISTINCT w.m) AS minutes_disrupted
FROM affecting a CROSS JOIN window_minutes w          -- w.m = 0 .. 59
WHERE a.event_start < date_add('minute', w.m + 1, a.w_start)
  AND a.event_end   > date_add('minute', w.m,     a.w_start)
GROUP BY 1, 2, 3
```

- **Orchestration and deployment.** The Hop workflow `src/hop/commute_pipeline.hwf` runs steps 00 to 04 and stops at the first failure (`evidence/06_hop_workflow.png`). Polaris (with PostgreSQL) and Trino are deployed from the Helm charts in `k8s/`, which only reference Kubernetes secrets (`evidence/07_k8s_services.png`). The processed files are stored under `s3://user-l-minet-ece/warehouse/` (`evidence/08_s3_processed.png`).

**Alternatives considered.** *DuckDB alone* was the simplest option: on Paul's Onyxia, `04_verify_duckdb.py` reads the full 80 MB export and recomputes the six results in **1.9 s** (1.1 s with the file in cache, `evidence/09_duckdb_measurements.jpg`). By comparison, the gold step alone takes **26.3 s** in Trino, and **20.6 s** on a second run (`evidence/10_trino_timing.png`), because it reads and writes Iceberg tables on S3 through Polaris. This difference is the price of the distributed stack on such a small dataset. We still kept DuckDB as the independent check rather than the main engine, because a single local process keeps no shared, versioned tables on S3 and does not show the distributed stack of the course. *Plain Parquet files on S3* instead of Iceberg were rejected: Trino would then need another metastore to find the tables, and rewriting the gold step would not be atomic. *Spark SQL for the gold layer* was possible, but every run would start a new Spark job on a pod that is already short of memory, while Trino queries the catalog directly. For matching incidents to our segments, we preferred a station keyword list to a manual or geographic classification, and measured its precision at **94 %** on 50 random events (section 5).

## 3. Data quality

The silver step keeps every row and adds flags, so that each choice stays visible (examples queried with DuckDB, `evidence/09_duckdb_measurements.jpg`):

- **Missing cause, 84 rows**, replaced by `Unknown` and kept. Example: 3 December 2025, RER A, 17:22–18:07, "Joinville-le-Pont - Poissy : suppression".
- **End before start, 1 row**, flagged `is_valid_period = false` and excluded from the gold layer. It is an advance notice: 16 October 2026, RER A, start 19:00, end 18:14, "Charles de Gaulle Étoile non desservie le 17 octobre".
- **Zero-length events, 23 rows**, kept: they can mark a morning as affected but add no disrupted minutes.
- **Planned works, 638 rows** (status `tx`), excluded from the answer, like the resolved events (`ok`).
- **Multi-day incidents** appear once per service day, and the key (service day, incident id, event index) is unique: deduplication removed no row.

## 4. Results

| Trip | Segment | Mornings affected | Share | Hours disrupted |
|---|---|---:|---:|---:|
| Linda | RER A Houilles – Étoile | 92 | 35.2 % | 64.6 |
| Linda | M6 Étoile – Bir-Hakeim | 37 | 14.2 % | 15.0 |
| **Linda** | **Whole trip** | **114** | **43.7 %** | **79.6** |
| Paul | RER B Sceaux – Denfert | 47 | 18.0 % | 36.0 |
| Paul | M6 Denfert – Bir-Hakeim | 30 | 11.5 % | 8.9 |
| **Paul** | **Whole trip** | **73** | **28.0 %** | **44.9** |

Table: Share of weekday mornings with an incident in progress between 07:30 and 08:30, and hours of the window disrupted (1 December 2025 – 30 November 2026).

To answer our question: an incident was in progress during the 07:30–08:30 window on **43.7 % of Linda's school mornings** (114 of 261) and on **28.0 % of Paul's** (73 of 261). In total, the window was disrupted for **79.6 hours** on Linda's route and **44.9 hours** on Paul's. For both of us, about 80 % of this time comes from the RER leg (64.6 of 79.6 hours on RER A, 36.0 of 44.9 on RER B), while the Metro 6 segment is affected on fewer mornings (14.2 % and 11.5 %).

## 5. Verification and limitations

`src/04_verify_duckdb.py` recomputes the result with DuckDB directly from the public export, without the silver table or the Spark and Trino code: 6,859 events in scope, 6,089 disruptions kept, and six rows identical to the gold table (`evidence/05_verification.png`). We also read 50 of the 425 retained events drawn at random: 47 really concern their segment, a precision of 94 % (`evidence/review_summary.md`). The three errors are a station quoted only as the train's direction, a station at the edge of a disrupted section outside our segment, and a closure announced the day before.

The figures measure exposure, not delay. 202 of the 425 retained events match only through a phrase such as "sur l'ensemble de la ligne", so some effects are probably overestimated. The 261 weekdays include public and school holidays, and the *Whole trip* hours add up both segments, so a minute disrupted on both legs counts twice.

## 6. With a dataset 100 times larger

The answer itself is a ratio over days, so more data (more years or more lines) would make it more robust without changing its meaning, but each layer would have to change. A 100 times larger extract (about 370 MB, 690,000 rows) would still fit on S3, but the full export (8 GB) would have to be filtered with Spark instead of the local Python script. Spark in `local[1]` with a 512 MB driver would no longer be enough: the silver job would need executors on the cluster (Spark on Kubernetes), more shuffle partitions and a namespace quota above our 4 GiB, and the Iceberg tables should be partitioned by month and line. The minute grid of the gold step creates up to 60 rows per event, so up to about 40 million rows, which Trino can handle only with workers (we run the coordinator alone, limited to 400 MB per query). DuckDB would remain a good check on one node after converting the CSV to Parquet.

## 7. Technical problems and solutions

- **Spark version.** The Onyxia service ships Spark 4.3, while the Iceberg runtime targets Spark 4.1: we installed PySpark 4.1.1 in a project `.venv` and ran it with `env -u SPARK_HOME -u PYTHONPATH`.
- **Memory.** The 2 GiB pod restarted during the silver job: we used `local[1]`, a 512 MB driver, two shuffle partitions, no Spark UI, and cached the DataFrame.
- **Expired S3 keys.** Polaris answered 403 because the temporary keys stored in the `polaris-s3` secret had expired: we renewed it with `kubectl patch` and restarted Polaris and Trino with `kubectl scale` (0 then 1), since `rollout restart` was blocked by the quota. This restart procedure is in the README.
- **`DROP TABLE` refused** by Polaris on a second run: replaced with `CREATE OR REPLACE TABLE`, which writes a new Iceberg snapshot.
- **Port variable.** Kubernetes injects `TRINO_PORT=tcp://<ip>:8080` in every pod of the namespace, which made `03_gold.py` fail in a fresh terminal; the script now keeps only the port number.
- **Configuration export.** `helm get values` returned nothing, because Polaris and Trino came from our own wrapper charts: we copied these charts into `k8s/`. No secret was ever committed.
