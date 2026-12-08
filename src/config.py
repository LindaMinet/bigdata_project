"""Commute definitions used by the gold layer.

Station names are written like silver.text_norm: lowercase, no accents,
words separated by single spaces (e.g. "charles de gaulle etoile").
"""

PERIOD_START = "2025-12-01"
PERIOD_END = "2026-11-30"

# Morning window, Paris local time, weekdays only
WINDOW_START = "07:30"
WINDOW_END = "08:30"

# Phrases meaning the whole line is affected (matched on the segment's line only)
WHOLE_LINE = [
    "ensemble de la ligne",
    "toute la ligne",
    "totalite de la ligne",
    "reste de la ligne",
]

TRIPS = {
    "linda_houilles": [
        {
            "segment": "RER A Houilles - Etoile",
            "line": "Ligne A",
            "stations": [
                "houilles", "nanterre universite", "nanterre prefecture",
                "la defense", "charles de gaulle etoile", "etoile",
            ],
        },
        {
            "segment": "M6 Etoile - Bir-Hakeim",
            "line": "Métro 6",
            "stations": [
                "charles de gaulle etoile", "etoile", "kleber", "boissiere",
                "trocadero", "passy", "bir hakeim",
            ],
        },
    ],
    "paul_sceaux": [
        {
            "segment": "RER B Sceaux - Denfert",
            "line": "Ligne B",
            "stations": [
                "sceaux", "bourg la reine", "bagneux", "arcueil cachan",
                "laplace", "gentilly", "cite universitaire", "denfert rochereau",
            ],
        },
        {
            "segment": "M6 Denfert - Bir-Hakeim",
            "line": "Métro 6",
            "stations": [
                "denfert rochereau", "raspail", "edgar quinet", "montparnasse bienvenue",
                "pasteur", "sevres lecourbe", "cambronne", "la motte picquet grenelle",
                "dupleix", "bir hakeim",
            ],
        },
    ],
}
