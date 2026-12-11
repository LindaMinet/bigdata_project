---
title: "Disruptions on our daily commute: one year of RER and Metro incidents"
author: "Linda MINET, Paul SIDROT (ING4 Data & AI, Group 1)"
date: "Big Data Frameworks final project, December 2026"
---

Repository: <https://github.com/LindaMinet/bigdata_project>

## 1. Question and dataset

Both of our commutes end on Metro 6 at Bir-Hakeim after a first leg on the RER. Linda comes from Houilles on RER A and changes at Charles de Gaulle-Étoile. Paul comes from Sceaux on RER B and changes at Denfert-Rochereau. Our question is: over one year, from 1 December 2025 to 30 November 2026, what share of our school mornings had an incident in progress on our route, and for how long in total was our commute window disrupted? A school morning is any weekday (Monday to Friday, 261 days), and the commute window runs from 07:30 to 08:30, Paris time.

The data is the incident history published by RATPstatus.fr (`historique_incidents.csv`, <https://ratpstatus.fr/export/>). It is built from the Île-de-France Mobilités open data (PRIM) and released under the Open Database License. We downloaded it on 8 December 2026: 80 MB and 135,799 rows covering all lines. Each row is one event of an incident, with its line, service day, start and end times, a status (`pb` disruption, `bq` interruption, `tx` planned works, `ok` resolved), and the title and message shown to passengers. Our raw extract (`src/00_extract.py`) keeps RER A, RER B and Metro 6 over the twelve months: 6,859 rows and 3.68 MB, stored on S3 as the bronze layer (Figure 1).

Two definitions shape the answer. An incident concerns a segment of a trip when it is on the segment's line and its text names one of the segment's stations or states that the whole line is affected (`src/config.py`). The *hours disrupted* count the minutes of the window during which such an incident was in progress. They measure our exposure to disruption, not the delay we actually suffered.

![Raw extract on Onyxia (8 December 2026, 15:28): `00_extract.py` keeps 6,859 rows (3.68 MB) of the full export.](../evidence/01_extraction.png){width=85%}

## 2. Pipeline architecture

*Linda.*

## 3. Results

*To be written.*

## 4. Verification and limits

*To be written.*

## 5. Technical problems and solutions

*Linda.*
