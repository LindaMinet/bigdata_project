"""Gold layer: morning commute disruption per trip, computed with Trino.

Reads lakehouse.silver.commute_events and writes two Iceberg tables:
- lakehouse.gold.commute_daily   : one row per trip, segment and weekday
- lakehouse.gold.commute_summary : share of mornings affected and hours lost
"""
import os

import trino

import config

TRINO_HOST = os.environ.get("TRINO_HOST", "trino")
TRINO_PORT = int(os.environ.get("TRINO_PORT", "8080").rsplit(":", 1)[-1])
TRINO_USER = os.environ.get("TRINO_USER", "l-minet-ece")


def minutes(hhmm):
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def segments_values():
    """One VALUES row per segment: (trip, segment, line, regex pattern)."""
    rows = []
    for trip, segments in config.TRIPS.items():
        for seg in segments:
            if not seg["stations"]:
                print(f"Skipped (no stations yet): {trip} / {seg['segment']}")
                continue
            words = "|".join(seg["stations"] + config.WHOLE_LINE)
            pattern = f"(^| )({words})( |$)"
            rows.append(f"('{trip}', '{seg['segment']}', '{seg['line']}', '{pattern}')")
    return ",\n    ".join(rows)


def daily_sql():
    start = minutes(config.WINDOW_START)
    length = minutes(config.WINDOW_END) - start
    return f"""
CREATE OR REPLACE TABLE lakehouse.gold.commute_daily AS
WITH segments (trip, segment, line, pattern) AS (
  VALUES
    {segments_values()}
),
days AS (
  SELECT d AS service_date
  FROM UNNEST(sequence(DATE '{config.PERIOD_START}', DATE '{config.PERIOD_END}', INTERVAL '1' DAY)) AS t(d)
  WHERE day_of_week(d) <= 5
),
window_minutes AS (
  SELECT m FROM UNNEST(sequence(0, {length - 1})) AS t(m)
),
hits AS (
  SELECT s.trip, s.segment, e.service_date, e.incident_id, e.event_start, e.event_end,
         date_add('minute', {start}, CAST(e.service_date AS timestamp(6))) AS w_start
  FROM lakehouse.silver.commute_events e
  JOIN segments s ON e.line = s.line AND regexp_like(e.text_norm, s.pattern)
  WHERE e.status IN ('disrupted', 'interrupted') AND e.is_valid_period
),
affecting AS (
  SELECT * FROM hits
  WHERE event_start <= date_add('minute', {length}, w_start) AND event_end >= w_start
),
incidents AS (
  SELECT trip, segment, service_date, count(DISTINCT incident_id) AS incidents
  FROM affecting GROUP BY 1, 2, 3
),
covered AS (
  SELECT a.trip, a.segment, a.service_date, count(DISTINCT w.m) AS minutes_disrupted
  FROM affecting a CROSS JOIN window_minutes w
  WHERE a.event_start < date_add('minute', w.m + 1, a.w_start)
    AND a.event_end > date_add('minute', w.m, a.w_start)
  GROUP BY 1, 2, 3
)
SELECT s.trip, s.segment, d.service_date,
       coalesce(i.incidents, 0) AS incidents,
       coalesce(c.minutes_disrupted, 0) AS minutes_disrupted,
       coalesce(i.incidents, 0) > 0 AS is_affected
FROM segments s
CROSS JOIN days d
LEFT JOIN incidents i
  ON i.trip = s.trip AND i.segment = s.segment AND i.service_date = d.service_date
LEFT JOIN covered c
  ON c.trip = s.trip AND c.segment = s.segment AND c.service_date = d.service_date
"""


SUMMARY_SQL = """
CREATE OR REPLACE TABLE lakehouse.gold.commute_summary AS
WITH by_segment AS (
  SELECT trip, segment, count(*) AS weekdays,
         count_if(is_affected) AS days_affected,
         sum(minutes_disrupted) AS minutes_disrupted
  FROM lakehouse.gold.commute_daily
  GROUP BY 1, 2
),
by_day AS (
  SELECT trip, service_date, bool_or(is_affected) AS affected,
         sum(minutes_disrupted) AS minutes_disrupted
  FROM lakehouse.gold.commute_daily
  GROUP BY 1, 2
),
by_trip AS (
  SELECT trip, 'Whole trip' AS segment, count(*) AS weekdays,
         count_if(affected) AS days_affected,
         sum(minutes_disrupted) AS minutes_disrupted
  FROM by_day
  GROUP BY 1
),
all_rows AS (
  SELECT * FROM by_segment
  UNION ALL
  SELECT * FROM by_trip
)
SELECT trip, segment, weekdays, days_affected,
       round(100e0 * days_affected / weekdays, 1) AS pct_days_affected,
       round(minutes_disrupted / 60e0, 1) AS hours_disrupted
FROM all_rows
"""


def run(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def main():
    conn = trino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT,
                               user=TRINO_USER, catalog="lakehouse")
    cur = conn.cursor()
    run(cur, "CREATE SCHEMA IF NOT EXISTS lakehouse.gold")
    run(cur, daily_sql())
    run(cur, SUMMARY_SQL)

    rows = run(cur, "SELECT * FROM lakehouse.gold.commute_summary ORDER BY trip, segment")
    print(f"Window {config.WINDOW_START}-{config.WINDOW_END}, weekdays "
          f"{config.PERIOD_START} -> {config.PERIOD_END}")
    print(f"{'trip':<16} {'segment':<26} {'days':>5} {'affected':>8} {'%':>6} {'hours':>6}")
    for trip, segment, weekdays, affected, pct, hours in rows:
        print(f"{trip:<16} {segment:<26} {weekdays:>5} {affected:>8} {pct:>6} {hours:>6}")


if __name__ == "__main__":
    main()
