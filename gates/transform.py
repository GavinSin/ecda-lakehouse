"""PySpark port of the production transform (ecda/transform.py as of commit f5a2ea2), for one business date.

Bronze rows -> typed, conformed DataFrames: centres, vacancy (long), fees, plus
the raw values no mapping recognised. Task 2 runs this, gates the result, and
writes staging tables for dates that pass.

Matching pandas exactly is the point, so every pandas behaviour that matters is
reproduced on purpose and commented where it happens:
  * pandas read every value as a stripped string and kept "" (keep_default_na=False);
    Spark's CSV reader gives NULL for empty fields, so _raw() turns NULL back into "".
  * maps return NULL for unknown values (pandas .map -> NaN).
  * the duplicate-programme rule sorts stably: ties keep file order (bronze _row_id).

Not ported yet: incidental charges, organisations and fee flags (not needed by the
gates; they come with silver).

Run directly to print a parity fingerprint for one date:
  python transform.py --date 2026-12-02
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:  # some Databricks run modes do not set __file__
    _HERE = os.getcwd()
sys.path.insert(0, _HERE)

import ecda_config as config  # noqa: E402

# Python's str.strip() removes Unicode whitespace and \x1c-\x1f; Spark's trim() removes
# only spaces. This regex matches what pandas stripped.
_WS = r"[\s\x1c-\x1f\u0085   -     　]"
_STRIP = rf"(?U)^{_WS}+|{_WS}+$"


@dataclass
class Transformed:
    centres: DataFrame
    vacancy: DataFrame
    fees: DataFrame
    unmatched_services: DataFrame
    unmapped: dict = field(default_factory=dict)
    stats: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# helpers: one per pandas idiom in the original
# ---------------------------------------------------------------------------
def _raw(spark: SparkSession, catalog: str, dataset: str, business_date: str) -> DataFrame:
    df = spark.table(f"{catalog}.bronze.{dataset}_raw").where(F.col("_business_date") == business_date)
    cols = [c for c in df.columns if not c.startswith("_")]
    return df.select(
        *[F.regexp_replace(F.coalesce(F.col(c), F.lit("")), _STRIP, "").alias(c) for c in cols],
        "_row_id",
    )


def _na(c) -> F.Column:
    """ECDA's literal 'na' (and empty) -> NULL."""
    c = F.col(c) if isinstance(c, str) else c
    return F.when(F.lower(c).isin("na", ""), None).otherwise(c)


def _map(c, mapping: dict) -> F.Column:
    """dict lookup; unknown -> NULL (pandas .map). try_element_at never raises on a miss."""
    m = F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])
    return F.try_element_at(m, F.col(c) if isinstance(c, str) else c)


def _bool(c: str) -> F.Column:
    return _map(F.lower(F.col(c)), {"yes": True, "no": False})


def _date(c: str) -> F.Column:
    # pandas: to_datetime(format="%Y-%m-%d", errors="coerce"). %m/%d accept 1 or 2 digits.
    return F.try_to_timestamp(F.col(c), F.lit("yyyy-M-d")).cast("date")


def _hash_text(c: F.Column, kind: str) -> F.Column:
    """What str() gave in pandas after fillna(''): True/False, ISO dates, '' for NULL."""
    if kind == "bool":
        return F.when(c, "True").when(~c, "False").otherwise("")
    if kind == "date":
        return F.coalesce(F.date_format(c, "yyyy-MM-dd"), F.lit(""))
    return F.coalesce(c, F.lit(""))


# ---------------------------------------------------------------------------
# centres + vacancy
# ---------------------------------------------------------------------------
_CENTRE_HASH_COLS = [
    ("centre_code", "str"), ("tp_code", "str"), ("centre_name", "str"), ("organisation_code", "str"),
    ("scheme_code", "str"), ("service_model", "str"), ("centre_address", "str"), ("postal_code", "str"),
    ("website", "str"), ("email", "str"), ("phone", "str"), ("spark_certified", "bool"),
    ("gst_registered", "bool"), ("provision_of_transport", "bool"), ("food_offered", "str"),
    ("second_languages", "str"), ("weekday_full_day", "str"), ("saturday", "str"),
    ("ecda_last_updated", "date"),
]


def transform_centres(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    def col_or_empty(name: str) -> F.Column:
        # raw.get("website_lifesg", ...) in pandas: older files lack the *_lifesg columns
        return F.col(name) if name in raw.columns else F.lit("")

    org_desc = _na("organisation_description")
    c = raw.select(
        "_row_id",
        _na("centre_code").alias("centre_code"),
        _na("tp_code").alias("tp_code"),
        _na("centre_name").alias("centre_name"),
        _na("organisation_code").alias("organisation_code"),
        org_desc.alias("organisation_description"),
        _na("service_model").alias("service_model"),
        # scheme_type and organisation_description are independent; MOE Kindergartens get their own code
        F.when(org_desc == "MOE Kindergarten", "MOE_KINDERGARTEN")
        .otherwise(F.coalesce(_map("scheme_type", config.SCHEME_MAP), F.lit("NONE")))
        .alias("scheme_code"),
        _na("centre_address").alias("centre_address"),
        _na("postal_code").alias("postal_code"),
        F.coalesce(_na("centre_website"), _na(col_or_empty("website_lifesg"))).alias("website"),
        F.coalesce(_na("centre_email_address"), _na(col_or_empty("emailaddress_lifesg"))).alias("email"),
        F.coalesce(_na("centre_contact_no"), _na(col_or_empty("contactno_lifesg"))).alias("phone"),
        _bool("spark_certified").alias("spark_certified"),
        _bool("gst_regisration").alias("gst_registered"),  # ECDA's typo, kept
        _bool("provision_of_transport").alias("provision_of_transport"),
        _na("food_offered").alias("food_offered"),
        _na("second_languages_offered").alias("second_languages"),
        _na("weekday_full_day").alias("weekday_full_day"),
        _na("saturday").alias("saturday"),
        _date("last_updated").alias("ecda_last_updated"),
        # Added by ECDA on 2026-12-02. Older files lack it; bronze shows NULL -> "" -> NA there,
        # the same as pandas' raw.get(..., "na"), so the rule below never fires for them.
        _na(col_or_empty("estimated_commencement_quarter")).alias("estimated_commencement_quarter"),
        # keep the raw vacancy columns for the reshape below
        *[c for c in raw.columns if "_vacancy_" in c],
    )
    # An UPCOMING site (extension or new premises of an existing centre) is identified by its
    # own tp_code. ECDA publishes it with the PARENT's centre_code, which collided with the
    # parent (11 duplicate keys on 2026-12-02). Move the parent's code aside so identity,
    # history and coalesce(centre_code, tp_code) never mistake the site for the parent.
    # Production commit f5a2ea2. parent_centre_code is computed before centre_code is cleared.
    upcoming = F.col("estimated_commencement_quarter").isNotNull() & F.col("tp_code").isNotNull()
    c = c.withColumn("parent_centre_code", F.when(upcoming, F.col("centre_code"))).withColumn(
        "centre_code", F.when(upcoming, F.lit(None).cast("string")).otherwise(F.col("centre_code"))
    )
    # centre_code alone is not a key: some rows carry the literal 'na'
    c = c.withColumn("centre_key", F.coalesce("centre_code", "tp_code")).withColumn(
        "is_provisional", F.col("centre_code").isNull()
    )
    c = c.withColumn(
        "row_hash",
        F.sha2(F.concat_ws("␟", *[_hash_text(F.col(n), k) for n, k in _CENTRE_HASH_COLS]), 256),
    )

    # vacancy -> long: 6 bands x 7 slots per centre
    band_to_level = {band: code for code, band in config.LEVEL_MAP.values() if band}
    cells = [
        F.struct(
            F.lit(band_to_level[band]).alias("level_code"),
            F.lit(i).alias("slot_index"),
            F.col(f"{band}_vacancy_{suffix}_month").alias("raw_status"),
        )
        for band in config.VACANCY_BANDS
        for i, suffix in enumerate(config.SLOT_SUFFIXES, start=1)
        if f"{band}_vacancy_{suffix}_month" in c.columns
    ]
    vacancy = (
        c.select("centre_key", F.explode(F.array(*cells)).alias("cell"))
        .select("centre_key", "cell.level_code", "cell.slot_index", _map("cell.raw_status", config.VACANCY_MAP).alias("status_code"))
        .where(F.col("status_code").isNotNull() & F.col("centre_key").isNotNull())
    )

    centres = c.drop(*[x for x in c.columns if "_vacancy_" in x])
    return centres, vacancy


# ---------------------------------------------------------------------------
# services -> fees
# ---------------------------------------------------------------------------
_FEE_KEY = ["centre_key", "level_code", "service_type_code", "citizenship_code"]


def transform_fees(raw: DataFrame, centre_keys: DataFrame) -> tuple[DataFrame, DataFrame, dict]:
    level_code_map = {label: code for label, (code, _band) in config.LEVEL_MAP.items()}
    service_code_map = {label: v[0] for label, v in config.SERVICE_TYPE_MAP.items()}
    core = F.col("service_label").isin(*config.CORE_SERVICE_LABELS)

    f = raw.select(
        "_row_id",
        F.col("centre_code").alias("centre_key"),
        _map("levels_offered", level_code_map).alias("level_code"),
        F.col("type_of_service").alias("service_label"),
        _map("type_of_citizenship", config.CITIZENSHIP_MAP).alias("citizenship_code"),
        F.expr("try_cast(fees AS DOUBLE)").alias("published_fee"),  # to_numeric(errors="coerce")
        _na("remarks").alias("remarks"),
        _date("last_updated").alias("ecda_last_updated"),
        F.col("levels_offered").alias("_raw_level"),
        F.col("type_of_citizenship").alias("_raw_citizenship"),
    )
    # 0 means "not published", never "free"
    f = f.withColumn("fee_is_unknown", F.coalesce("published_fee", F.lit(0.0)) == 0)
    f = f.withColumn(
        "service_type_code",
        F.when(core, _map("service_label", service_code_map)).otherwise(F.col("service_label")),
    )

    # The words ECDA published that no map recognised, taken before rows are filtered.
    def unmapped_values(raw_col: str, mapped_col: str) -> list[str]:
        rows = f.where(F.col(mapped_col).isNull()).select(raw_col).distinct().collect()
        return sorted(r[0] for r in rows)

    unmapped = {
        "levels_offered": unmapped_values("_raw_level", "level_code"),
        "type_of_citizenship": unmapped_values("_raw_citizenship", "citizenship_code"),
    }

    keys = centre_keys.select(F.col("centre_key").alias("_k")).distinct()
    unmatched = f.join(keys, f.centre_key == keys._k, "left_anti")
    f = f.join(keys, f.centre_key == keys._k, "left_semi")

    # ---- duplicate programme rule -----------------------------------------
    # Tier 1: the row with no remarks is the standard programme.
    # Tier 2: otherwise the lowest fee. Ties keep file order (pandas mergesort is stable).
    # pandas groupby drops groups with a NULL key: those rows get no rank and fall
    # through to VARIANT. Only possible when a vocabulary gate already BLOCKs.
    any_key_null = F.greatest(*[F.col(k).isNull() for k in _FEE_KEY])
    by_key = Window.partitionBy(*_FEE_KEY)
    ordered = by_key.orderBy(
        F.col("remarks").isNull().desc(), F.col("published_fee").asc_nulls_last(), F.col("_row_id").asc()
    )
    f = (
        f.withColumn("_has_plain", F.max(F.col("remarks").isNull()).over(by_key))
        .withColumn("variant_rank", F.when(any_key_null, None).otherwise(F.row_number().over(ordered) - 1))
        .withColumn(
            "selection_rule",
            F.when(F.coalesce(F.col("variant_rank") != 0, F.lit(True)), "VARIANT")
            .when(F.col("_has_plain"), "TIER1_PLAIN_REMARKS")
            .otherwise("TIER2_LOWEST_FEE"),
        )
        .withColumn(
            "fee_class",
            F.when(~core, "NON_CORE")
            .when(F.col("level_code") == "STUDENT_CARE", "NON_CORE")  # no vacancy band, off pricing pages
            .when(F.col("variant_rank") == 0, "CORE")
            .otherwise("VARIANT"),
        )
        .drop("_has_plain", "service_label", "_raw_level", "_raw_citizenship")
    )
    unmatched = unmatched.drop("_raw_level", "_raw_citizenship")
    return f, unmatched, unmapped


# ---------------------------------------------------------------------------
def transform_date(spark: SparkSession, catalog: str, business_date: str) -> Transformed:
    centres, vacancy = transform_centres(_raw(spark, catalog, "centres", business_date))
    centres, vacancy = centres.cache(), vacancy.cache()
    keys = centres.where(F.col("centre_key").isNotNull()).select("centre_key")
    fees, unmatched, unmapped = transform_fees(_raw(spark, catalog, "services", business_date), keys)
    fees = fees.cache()

    fee_counts = {r["fee_class"]: r["n"] for r in fees.groupBy("fee_class").agg(F.count("*").alias("n")).collect()}
    stats = {
        "centre_rows": centres.count(),
        "centre_keys": centres.select("centre_key").distinct().where(F.col("centre_key").isNotNull()).count(),
        "provisional": centres.where("is_provisional").count(),
        "fee_rows": fees.count(),
        "fee_core": fee_counts.get("CORE", 0),
        "fee_variant": fee_counts.get("VARIANT", 0),
        "fee_non_core": fee_counts.get("NON_CORE", 0),
        "vacancy_cells": vacancy.count(),
        "unmatched_service_rows": unmatched.count(),
    }
    return Transformed(centres, vacancy, fees, unmatched, unmapped, stats)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--date", required=True)
    args = parser.parse_args()

    sys.path.insert(0, os.path.join(_HERE, "..", "parity"))
    from fingerprint import fingerprint  # noqa: E402

    spark = SparkSession.builder.getOrCreate()
    t = transform_date(spark, args.catalog, args.date)
    fp = fingerprint(
        centres=[r.asDict() for r in t.centres.collect()],
        fees=[r.asDict() for r in t.fees.collect()],
        vacancy=[r.asDict() for r in t.vacancy.collect()],
        unmapped=t.unmapped,
        stats=t.stats,
    )
    print("FINGERPRINT " + json.dumps(fp, sort_keys=True))


if __name__ == "__main__":
    main()
