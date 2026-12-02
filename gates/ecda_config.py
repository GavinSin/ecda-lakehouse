"""ECDA vocabularies and gate thresholds, copied from the production pipeline's ecda/config.py.

Keep these identical to production: gate parity depends on it.
"""

# The N1/N2 trap is encoded here once. Never string-match level names anywhere.
LEVEL_MAP = {
    "Infant (2 to 18 mths)":            ("INFANT",       "infant"),
    "Playgroup (18 mths to 2 yrs old)": ("PG",           "pg"),
    "Pre-Nursery (3 yrs old)":          ("N1",           "n1"),   # NOT "Nursery"
    "Nursery (4 yrs old)":              ("N2",           "n2"),
    "Kindergarten 1 (5 yrs old)":       ("K1",           "k1"),
    "Kindergarten 2 (6 yrs old)":       ("K2",           "k2"),
    "Student Care":                     ("STUDENT_CARE", None),   # no vacancy band
}

SERVICE_TYPE_MAP = {
    "Full Day":       ("FULL_DAY",    "MONTHLY", True),
    "Half Day AM":    ("HALF_DAY_AM", "MONTHLY", True),
    "Half Day PM":    ("HALF_DAY_PM", "MONTHLY", True),
    "Emergency Care": ("EMERGENCY",   "DAILY",   True),
}
CORE_SERVICE_LABELS = set(SERVICE_TYPE_MAP)

CITIZENSHIP_MAP = {"SC": "SC", "SPR": "SPR", "Others": "OTHERS"}

VACANCY_MAP = {
    "Available":      "AVAILABLE",
    "Limited":        "LIMITED",
    "Full":           "FULL",
    "Not Applicable": "NOT_APPLICABLE",
}

SCHEME_MAP = {
    "Anchor Operator Scheme":  "AOP",
    "Partner Operator Scheme": "POP",
    "na":                      "NONE",
}

FREQUENCY_MAP = {
    "Once": "ONCE", "Annually": "ANNUALLY", "Biannually": "BIANNUALLY",
    "Quarterly": "QUARTERLY", "Monthly": "MONTHLY",
    "Weekly": "WEEKLY", "Daily": "DAILY",
}

# slot 1 == ECDA "current_month"
SLOT_SUFFIXES = ["current", "next", "third", "fourth", "fifth", "sixth", "seventh"]
VACANCY_BANDS = ["infant", "pg", "n1", "n2", "k1", "k2"]

# --- gate thresholds -------------------------------------------------------
VOLUME_TOLERANCE = 0.10          # +/- 10% row count vs previous accepted load
MAX_FEED_LAG_DAYS = 14           # business_date - max(last_updated)
MAX_DISAPPEARED_CENTRES = 20     # above this, stop and resolve identities
ROUND_CAP_VALUES = {1000, 5000, 10000, 25000, 32000, 50000, 100000}
FEE_MAX_PLAUSIBLE = 10000
CONFESSION_PATTERN = r"wrong|incorrect|error|accident|duplicate|lumped|by mistake"
