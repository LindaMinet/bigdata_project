"""Independent verification of the gold results with DuckDB.

Recomputes the share of school mornings affected and the disrupted time per trip
directly from the public RATPstatus export, without the silver table and without
the Spark/Trino code. Only the commute definitions in src/config.py are shared.

Run from the project root:
    wget -O data/historique_incidents.csv https://ratpstatus.fr/export/historique_incidents.csv
    .venv/bin/python src/04_verify_duckdb.py

Outputs: a comparison table with the gold results, and evidence/review_sample.csv
(50 retained events drawn at random, for a manual check of the station matching).
"""
import csv
import random
from pathlib import Path

import duckdb

import config

SOURCE = Path("data/historique_incidents.csv")
SAMPLE_FILE = Path("evidence/review_sample.csv")
SAMPLE_SIZE = 50
SEED = 2026
LINES = sorted({seg["line"] for segments in config.TRIPS.values() for seg in segments})

# Results of lakehouse.gold.commute_summary (src/03_gold.py), for comparison:
# (trip, segment) -> (days affected, % of weekdays, hours disrupted)
GOLD = {
    ("linda_houilles", "M6 Etoile - Bir-Hakeim"): (37, 14.2, 15.0),
    ("linda_houilles", "RER A Houilles - Etoile"): (92, 35.2, 64.6),
    ("linda_houilles", "Whole trip"): (114, 43.7, 79.6),
    ("paul_sceaux", "M6 Denfert - Bir-Hakeim"): (30, 11.5, 8.9),
    ("paul_sceaux", "RER B Sceaux - Denfert"): (47, 18.0, 36.0),
    ("paul_sceaux", "Whole trip"): (73, 28.0, 44.9),
}


def minutes(hhmm):
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def load_events(con):
    """Raw rows -> one row per event, with the normalised text used for matching."""
    lines = ", ".join(f"'{line}'" for line in LINES)
    con.execute(f"""
    CREATE TABLE events AS
    WITH src AS (
      -- The export escapes quotes inside fields with a backslash (\\")
      SELECT * FROM read_csv('{SOURCE}', delim = ';', header = true, quote = '"',
                             escape = '\\', all_varchar = true)
      WHERE ligne IN ({lines})
        AND "date journee" BETWEEN '{config.PERIOD_START}' AND '{config.PERIOD_END}'
    ),
    dedup AS (
      SELECT * FROM src
      QUALIFY row_number() OVER (
        PARTITION BY "date journee", "id incident", "index evenement"
        ORDER BY "id evenement") = 1
    )
    SELECT CAST("date journee" AS DATE)              AS service_date,
           ligne                                     AS line,
           "id incident"                             AS incident_id,
           CAST("index evenement" AS INTEGER)        AS event_index,
           "statut evenement"                        AS status_code,
           CAST("date de début evenement" AS TIMESTAMP) AS event_start,
           CAST("date de fin evenement" AS TIMESTAMP)   AS event_end,
           "titre evenement"                         AS title,
           "message evenement"                       AS message,
           trim(regexp_replace(
                  strip_accents(lower(concat_ws(' ', "titre evenement", "message evenement"))),
                  '[^a-z0-9]+', ' ', 'g'))           AS text_norm
    FROM dedup
    """)
    rows, kept = con.execute("""
        SELECT count(*), count_if(status_code IN ('pb', 'bq') AND event_end >= event_start)
        FROM events""").fetchone()
    print(f"Events in scope (3 lines, 12 months, deduplicated): {rows}")
    print(f"Disruptions kept (status pb/bq, end >= start): {kept}")


def load_segments(con):
    """One row per segment, with a whole-word regex on its stations and WHOLE_LINE phrases."""
    con.execute("CREATE TABLE segments (trip VARCHAR,segment VARCHAR,line VARCHAR,pattern VARCHAR)")
    for trip, segments in config.TRIPS.items():
        for seg in segments:
            words = "|".join(seg["stations"] + config.WHOLE_LINE)
            con.execute("INSERT INTO segments VALUES (?, ?, ?, ?)",
                        [trip, seg["segment"], seg["line"], f"(^| )({words})( |$)"])


def compute(con):
    """Per segment and per weekday: is the window touched, and how many minutes are covered."""
    start = minutes(config.WINDOW_START)
    length = minutes(config.WINDOW_END) - start
    con.execute(f"""
    CREATE TABLE weekdays AS
    SELECT CAST(d AS DATE) AS service_date
    FROM generate_series(DATE '{config.PERIOD_START}', DATE '{config.PERIOD_END}',
                         INTERVAL 1 DAY) AS t(d)
    WHERE isodow(d) <= 5
    """)
    # Event times in the export are local Paris times (naive timestamps), so the
    # window is simply service_date + 07:30 -> service_date + 08:30.
    con.execute(f"""
    CREATE TABLE affecting AS
    SELECT s.trip, s.segment, e.*,
           e.service_date + INTERVAL {start} MINUTE AS w_start
    FROM events e
    JOIN segments s ON e.line = s.line AND regexp_matches(e.text_norm, s.pattern)
    JOIN weekdays d ON d.service_date = e.service_date
    WHERE e.status_code IN ('pb', 'bq')
      AND e.event_end >= e.event_start
      AND e.event_start <= e.service_date + INTERVAL {start + length} MINUTE
      AND e.event_end   >= e.service_date + INTERVAL {start} MINUTE
    """)
    con.execute(f"""
    CREATE TABLE daily AS
    WITH covered AS (
      SELECT a.trip, a.segment, a.service_date, count(DISTINCT m.m) AS minutes_disrupted
      FROM affecting a, range(0, {length}) AS m(m)
      WHERE a.event_start < a.w_start + to_minutes(m.m + 1)
        AND a.event_end   > a.w_start + to_minutes(m.m)
      GROUP BY ALL
    ),
    touched AS (SELECT DISTINCT trip, segment, service_date FROM affecting)
    SELECT s.trip, s.segment, d.service_date,
           t.service_date IS NOT NULL         AS is_affected,
           coalesce(c.minutes_disrupted, 0)   AS minutes_disrupted
    FROM segments s CROSS JOIN weekdays d
    LEFT JOIN touched t USING (trip, segment, service_date)
    LEFT JOIN covered c USING (trip, segment, service_date)
    """)
    return con.execute("""
    WITH by_segment AS (
      SELECT trip, segment, count(*) AS weekdays, count_if(is_affected) AS days,
             sum(minutes_disrupted) AS minutes
      FROM daily GROUP BY ALL
    ),
    by_trip AS (
      SELECT trip, 'Whole trip' AS segment, count(*) AS weekdays,
             count_if(affected) AS days, sum(minutes) AS minutes
      FROM (SELECT trip, service_date, bool_or(is_affected) AS affected,
                   sum(minutes_disrupted) AS minutes
            FROM daily GROUP BY ALL)
      GROUP BY ALL
    )
    SELECT trip, segment, weekdays, days,
           round(100 * days / weekdays, 1) AS pct, round(minutes / 60, 1) AS hours
    FROM (SELECT * FROM by_segment UNION ALL SELECT * FROM by_trip)
    ORDER BY trip, segment
    """).fetchall()


def compare(rows):
    print(f"\nWindow {config.WINDOW_START}-{config.WINDOW_END}, weekdays "
          f"{config.PERIOD_START} -> {config.PERIOD_END}")
    print(f"{'trip':<15} {'segment':<24} {'days':>4} {'aff.':>5} {'%':>5} {'hours':>6}"
          f"   | gold: {'aff.':>4} {'%':>5} {'hours':>6} | diff")
    for trip, segment, weekdays, days, pct, hours in rows:
        g_days, g_pct, g_hours = GOLD[(trip, segment)]
        diff = "same" if (days, pct, hours) == (g_days, g_pct, g_hours) else \
            f"{days - g_days:+d} d, {hours - g_hours:+.1f} h"
        print(f"{trip:<15} {segment:<24} {weekdays:>4} {days:>5} {pct:>5} {hours:>6}"
              f"   |       {g_days:>4} {g_pct:>5} {g_hours:>6} | {diff}")


def write_review_sample(con):
    """50 retained (trip, segment, event) rows drawn with a fixed seed, for manual review."""
    if SAMPLE_FILE.exists():
        print(f"\n{SAMPLE_FILE} already exists (manual review): not overwritten")
        return
    rows = con.execute("""
        SELECT trip, segment, service_date, line, status_code, title, message
        FROM affecting
        ORDER BY trip, segment, service_date, incident_id, event_index
    """).fetchall()
    sample = random.Random(SEED).sample(rows, SAMPLE_SIZE)
    sample.sort(key=lambda r: (r[0], r[1], r[2]))
    status = {"pb": "disrupted", "bq": "interrupted"}
    SAMPLE_FILE.parent.mkdir(exist_ok=True)
    with SAMPLE_FILE.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["trip", "segment", "date", "line", "status", "text", "correct", "comment"])
        for trip, segment, day, line, code, title, message in sample:
            text = " | ".join(p.strip() for p in (title, message) if p)
            writer.writerow([trip, segment, day, line, status[code], text, "", ""])
    print(f"\n{SAMPLE_SIZE} of {len(rows)} retained events written to {SAMPLE_FILE} (seed {SEED})")


def main():
    con = duckdb.connect()
    load_events(con)
    load_segments(con)
    compare(compute(con))
    write_review_sample(con)


if __name__ == "__main__":
    main()
