# Manual review of the station matching

`review_sample.csv` holds 50 retained events drawn at random (seed 2026) from the 425 (trip, segment, event) rows that touch the 07:30–08:30 window in `src/04_verify_duckdb.py`. For each one we checked whether the message really concerns the segment it was assigned to (`correct` = yes/no, reason in `comment`).

**Precision: 47 / 50 = 94 %** (95 % Wilson interval: 84 %–98 %).

| Segment | Reviewed | Correct |
|---|---|---|
| RER A Houilles - Etoile | 23 | 22 |
| M6 Etoile - Bir-Hakeim | 8 | 7 |
| RER B Sceaux - Denfert | 13 | 12 |
| M6 Denfert - Bir-Hakeim | 6 | 6 |

The three errors are of three kinds:

- **Direction of travel**: a station of the segment is only the direction of the train ("between Nationale and Place d'Italie towards Charles de Gaulle – Étoile").
- **Boundary station**: a station of the segment is the end of an affected section that lies outside the segment ("between Paris Nord and Denfert-Rochereau").
- **Advance notice**: the message announces a future closure (Étoile not served on 14 July, posted on 13 July).

Two limits are worth keeping in mind. Many matches rely on the operator's whole-line wording: 202 of the 425 retained rows match only through a phrase such as "sur l'ensemble de la ligne" or "sur le reste de la ligne". In two reviewed cases the interruption was on another branch and only "the rest of the line" was disrupted, so the real effect on the segment was probably small. We also looked for missed matches caused by abbreviated names ("Montparnasse", "Denfert", "CDG", "Ch. de G."): no unmatched event touching the window contains one of these forms.
