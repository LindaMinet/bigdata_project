"""Extract RER A, RER B and Metro 6 incidents over 12 months from the RATPstatus export."""
import csv
from pathlib import Path

SOURCE = Path("data/historique_incidents.csv")
TARGET = Path("data/historique_incidents_rerA_rerB_m6_2025-12_2026-11.csv")
LINES = {"Ligne A", "Ligne B", "Métro 6"}
START, END = "2025-12-01", "2026-11-30"

kept = 0
with SOURCE.open(encoding="utf-8", newline="") as src, \
     TARGET.open("w", encoding="utf-8", newline="") as dst:
    reader = csv.DictReader(src, delimiter=";")
    writer = csv.DictWriter(dst, fieldnames=reader.fieldnames, delimiter=";")
    writer.writeheader()
    for row in reader:
        if row["ligne"] in LINES and START <= row["date journee"] <= END:
            writer.writerow(row)
            kept += 1

size_mb = TARGET.stat().st_size / 1e6
print(f"{kept} rows kept -> {TARGET} ({size_mb:.2f} MB)")