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

Both of our commutes end on Metro 6 at Bir-Hakeim after a first leg on the RER. Linda comes from Houilles on RER A and changes at Charles de Gaulle-Étoile. Paul comes from Sceaux on RER B and changes at Denfert-Rochereau. Our question is: over one year, from 1 December 2025 to 30 November 2026, what share of our school mornings had an incident in progress on our route, and for how long in total was our commute window disrupted? A school morning is any weekday (Monday to Friday, 261 days), and the commute window runs from 07:30 to 08:30, Paris time.

The data is the incident history published by RATPstatus.fr (`historique_incidents.csv`, <https://ratpstatus.fr/export/>). It is built from the Île-de-France Mobilités open data (PRIM) and released under the Open Database License. We downloaded it on 8 December 2026: 80 MB and 135,799 rows covering all lines. Each row is one event of an incident, with its line, service day, start and end times, a status (`pb` disruption, `bq` interruption, `tx` planned works, `ok` resolved), and the title and message shown to passengers. Our raw extract (`src/00_extract.py`) keeps RER A, RER B and Metro 6 over the twelve months: 6,859 rows and 3.68 MB, stored on S3 as the bronze layer (Figure 1).

Two definitions shape the answer. An incident concerns a segment of a trip when it is on the segment's line and its text names one of the segment's stations or states that the whole line is affected (`src/config.py`). The *hours disrupted* count the minutes of the window during which such an incident was in progress. They measure our exposure to disruption, not the delay we actually suffered.

![Raw extract on Onyxia (8 December 2026, 15:28): `00_extract.py` keeps 6,859 rows (3.68 MB) of the full export.](../evidence/01_extraction.png){width=85%}

## 2. Pipeline architecture

The pipeline follows the medallion architecture seen in class and runs entirely in our Onyxia namespace. S3 stores the files, PySpark cleans the data, the tables are Iceberg tables registered in the Polaris REST catalog, and Trino computes the final answer in SQL (Figure 2).

![Pipeline architecture: one script per layer in `src/`, Polaris catalogs the Iceberg tables, DuckDB recomputes the result from the public source.](figures/architecture.png){width=90%}

The bronze layer is the raw extract described in section 1. `00_extract.py` filters the full export, and `01_upload_raw.sh` copies the file unchanged to `s3://user-l-minet-ece/bigdata_project/raw/`.

The silver layer is built by `02_silver.py` with PySpark 4.1.1. It reads the CSV from S3, renames the columns in English, turns dates and times into real timestamps and translates the status codes. It also adds a normalised copy of the message (lower case, no accents) that is later used to look for station names, and removes duplicates on the service day, incident id and event index. Doubtful rows are flagged rather than deleted: 84 events have no cause, 1 ends before it starts, 23 last zero minutes and 638 are planned works. The result is the Iceberg table `silver.commute_events`, with 6,859 rows.

The gold layer is computed by `03_gold.py`, which sends SQL to Trino. Trino reads the silver table through the same Polaris catalog, and the stations of each segment and the time window come from `src/config.py`, so a trip can be changed without touching the SQL. For each segment and each weekday, the script counts the distinct minutes of the 07:30–08:30 window covered by at least one incident, so that two overlapping incidents on the same segment are not counted twice:

```sql
SELECT a.trip, a.segment, a.service_date, count(DISTINCT w.m) AS minutes_disrupted
FROM affecting a CROSS JOIN window_minutes w          -- w.m = 0 .. 59
WHERE a.event_start < date_add('minute', w.m + 1, a.w_start)
  AND a.event_end   > date_add('minute', w.m,     a.w_start)
GROUP BY 1, 2, 3
```

It writes two Iceberg tables, `gold.commute_daily` (one row per trip, segment and weekday) and `gold.commute_summary` (the answer to our question), with `CREATE OR REPLACE TABLE` so that the step can be run again.

Around these three layers, the Apache Hop workflow `hop/commute_pipeline.hwf` runs the scripts 00 to 04 in order and stops at the first step that fails. Polaris, with its PostgreSQL database, and Trino are deployed from the Helm charts in `k8s/`. These charts only refer to Kubernetes secrets by name, so no password or key is stored in the repository.

## 3. Results

Table 1 is the content of `gold.commute_summary` (`evidence/04_gold.png`). The share is computed over the 261 weekdays of the year.

| Trip | Segment | Mornings affected | Share | Hours disrupted |
|---|---|---:|---:|---:|
| Linda | RER A Houilles – Étoile | 92 | 35.2 % | 64.6 |
| Linda | M6 Étoile – Bir-Hakeim | 37 | 14.2 % | 15.0 |
| **Linda** | **Whole trip** | **114** | **43.7 %** | **79.6** |
| Paul | RER B Sceaux – Denfert | 47 | 18.0 % | 36.0 |
| Paul | M6 Denfert – Bir-Hakeim | 30 | 11.5 % | 8.9 |
| **Paul** | **Whole trip** | **73** | **28.0 %** | **44.9** |

Table: Share of weekday mornings with an incident in progress between 07:30 and 08:30, and hours of the window disrupted (1 December 2025 – 30 November 2026).

Almost one school morning in two (43.7 %) had an incident on Linda's route, against a little more than one in four (28.0 %) for Paul. In both cases the RER leg is the main cause: it accounts for about 80 % of the disrupted hours (64.6 of 79.6 for Linda, 36.0 of 44.9 for Paul). The two Metro 6 segments are much closer to each other (14.2 % and 11.5 %), so the gap between our commutes comes mostly from RER A compared with RER B.

## 4. Verification and limits

To check the result independently, `src/04_verify_duckdb.py` recomputes it with DuckDB directly from the public export, without the silver table or the Spark and Trino code. It applies the same rules written in plain SQL: 6,859 events in scope and 6,089 disruptions kept. The six rows are identical to the gold table (`evidence/05_verification.png`).

We also checked the station matching by hand. We drew 50 of the 425 retained events at random and read each message: 47 really concern the segment they were assigned to, a precision of 94 % (`evidence/review_summary.md`). The three errors are a station quoted only as the direction of the train, a station at the edge of a disrupted section lying outside our segment, and a closure announced the day before.

The figures have four main limits:

- **Exposure, not delay.** The hours disrupted say when an incident was in progress, not how late we actually were.
- **Whole-line wording.** 202 of the 425 retained events match only through a phrase such as "sur l'ensemble de la ligne". Some of them concern another branch, so their effect on our segment is probably smaller than counted.
- **Calendar.** The 261 weekdays include public holidays and school holidays, when we did not travel.
- **Double counting.** The *Whole trip* hours add up the two segments, so a minute disrupted on both legs is counted twice.

## 5. Technical problems and solutions

The first problem was a version conflict. The Onyxia service comes with Spark 4.3, but the Iceberg runtime we needed targets Spark 4.1. We installed PySpark 4.1.1 in a virtual environment of the project and ran the silver script with `env -u SPARK_HOME -u PYTHONPATH`, so that the service's own Spark is ignored.

The second problem was memory. Our VS Code pod is limited to 2 GiB and already uses about 1.2 GiB at rest, so it restarted several times during the silver job. We ran Spark on a single core with a 512 MB driver, two shuffle partitions and the Spark UI disabled, and we cached the silver DataFrame before using it twice.

The third problem appeared when Spark tried to commit the Iceberg table: Polaris answered with an HTTP 403 error. Polaris was still using the temporary S3 keys stored ten days earlier in the `polaris-s3` secret, and these keys had expired. We renewed the secret with `kubectl patch`, then restarted Polaris and Trino by scaling them to 0 and back to 1, because `kubectl rollout restart` was refused by the namespace quota. Since Onyxia keys are always temporary, this procedure is written in the README.

The fourth problem came when we ran the gold step a second time. Trino could not drop the existing tables, because Polaris refuses the deletion of the data files that Trino asks for. We replaced `DROP TABLE` with `CREATE OR REPLACE TABLE`: Iceberg simply writes a new version of the same table, and the step can now be run as often as needed.

Finally, `helm get values` returned nothing when we exported the configuration of Polaris and Trino, because both had been installed from our own small Helm charts during the labs. We copied these charts into `k8s/` and replaced the example password they contained with a placeholder. Throughout the project, secrets were never committed: the Polaris credential is read from a Kubernetes secret into an environment variable at run time.
