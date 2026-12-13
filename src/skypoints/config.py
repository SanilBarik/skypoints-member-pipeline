"""Constants, table names and per-source layouts."""
import re

CATALOG = "skypoints"
BRONZE = f"{CATALOG}.skypoints_bronze"
SILVER = f"{CATALOG}.skypoints_silver"
GOLD = f"{CATALOG}.skypoints_gold"

LANDING = f"/Volumes/{CATALOG}/skypoints_bronze/landing"          # input files, one folder per feed
CHECKPOINTS = f"/Volumes/{CATALOG}/skypoints_bronze/checkpoints"

T_RAW_MEMBER = f"{BRONZE}.member_feed_raw"
T_RAW_COUNTRY = {code: f"{BRONZE}.member_{code.lower()}_raw" for code in ("AUS", "USA", "IND")}
T_RAW_REDEMPTION = f"{BRONZE}.redemption_feed_raw"
T_STG_MEMBER = f"{SILVER}.stg_member"
T_STG_REDEMPTION = f"{SILVER}.stg_redemption"
T_REGISTRY = f"{GOLD}.member_registry"
T_TMP_APPLY = f"{SILVER}.tmp_apply"
T_REDEMPTION = f"{GOLD}.redemption"

# ---------- business rules ----------
STALE_AFTER_DAYS = 90
MIN_AGE, MAX_AGE = 0, 120

VALID_TIERS = ["PLT", "GLD", "SLV"]
VALID_ACTIVE_FLAGS = ["A", "I"]
VALID_TXN_STATUS = ["COMPLETED", "PENDING"]

# strings that really mean "no value"
NULL_TOKENS = ["", "NULL", "N/A", "NA", "NONE", "NAN"]

# max lengths from the field table in the design doc
FIELD_LENGTHS = {"member_id": 18, "member_name": 255, "tier_code": 5,
                 "agent_name": 255, "state": 5, "country": 5}

# the feed is not consistent (AU vs AUS, PHIL ...) so map everything to one code
COUNTRY_ALIASES = {
    "AUS": ["AU", "AUS", "AUSTRALIA"],
    "USA": ["US", "USA"],
    "IND": ["IN", "IND", "INDIA"],
    "PHL": ["PH", "PHL", "PHIL"],
    "CAN": ["CAN", "CANADA"],
}

COUNTRY_TABLES = {
    "AUS": f"{GOLD}.table_australia",
    "USA": f"{GOLD}.table_usa",
    "IND": f"{GOLD}.table_india",
    "PHL": f"{GOLD}.table_philippines",
    "CAN": f"{GOLD}.table_canada",
}

# ---------- date layouts (Spark patterns): (pattern, zero-pad width or None) ----------
# USA file has the leading zero eaten (6152022 is really 06152022), hence the pad.
MASTER_DATES = {
    "enrollment_date": ("yyyyMMdd", None),
    "last_flight_date": ("yyyyMMdd", None),
    "dob": ("ddMMyyyy", 8),
}

# The three country files each have their own column names and date style.
# "columns" maps the file header (lower case, spaces -> _) to the common name.
SOURCES = {
    "AUS": {
        "country": "AUS",
        "columns": {
            "unique_id": "member_id",
            "member_name": "member_name",
            "tier_type": "tier_code",
            "date_of_birth": "dob",
            "date_of_enrollment": "enrollment_date",
            "date_of_flight": "last_flight_date",
        },
        "dates": {c: ("yyyy-MM-dd", None) for c in ("dob", "enrollment_date", "last_flight_date")},
    },
    "USA": {
        "country": "USA",
        "columns": {
            "id": "member_id",
            "name": "member_name",
            "tiercode": "tier_code",
            "enrollmentdate": "enrollment_date",
            "flightdate": "last_flight_date",
        },
        "dates": {c: ("MMddyyyy", 8) for c in ("enrollment_date", "last_flight_date")},
    },
    "IND": {
        "country": "IND",
        "columns": {
            "id": "member_id",
            "name": "member_name",
            "dob": "dob",
            "tiercode": "tier_code",
            "enrollmentdate": "enrollment_date",
            "individual_or_corporate": "member_type",
            "flight_date": "last_flight_date",
        },
        "dates": {c: ("M/d/yyyy", None) for c in ("dob", "enrollment_date", "last_flight_date")},
    },
}

DATE_COLUMNS = ["enrollment_date", "last_flight_date", "dob"]


def snake(name):
    """'Date of Birth' -> 'date_of_birth' (Delta column names cannot have spaces)."""
    return re.sub(r"\W+", "_", name.strip().lower()).strip("_")
