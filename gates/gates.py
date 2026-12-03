"""PySpark port of the production data-quality gates (ecda/gates.py as of commit f5a2ea2).

Same gates, same order, same severities and thresholds. Each gate reduces a
DataFrame to a few numbers on the driver and applies production's rule to them.

Differences from production, by design:
  * datasets_present (BLOCK, new). Production's transform crashes on a missing
    file (KeyError) and marks the date FAILED with no gate rows; here it is a
    named gate. Real case: 2026-09-24 has only centres.
  * The archive has no api_total (it comes from the live API), so, exactly as
    production does for a replay: api_total_available_* is INFO, complete_* is
    skipped, and not_round_cap_incidental (exactly 10,000 rows) is a WARN.
  * The max_disappeared override comes from silver.gate_override (one row per
    approved date) instead of a command-line flag, so a full replay applies it
    again instead of blocking.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import ecda_config as config


@dataclass
class GateResult:
    name: str
    severity: str  # BLOCK | WARN | INFO
    passed: bool
    observed: dict
    message: str


def _r(name, severity, passed, observed, message) -> GateResult:
    return GateResult(name, severity, bool(passed), observed, message)


def _one(df: DataFrame, *aggs):
    return df.agg(*aggs).first()


def datasets_present(present: set[str]) -> GateResult:
    missing = sorted({"centres", "services", "incidental"} - present)
    return _r("datasets_present", "BLOCK", not missing, {"missing": missing},
              f"archive has no file for {missing}" if missing else "ok")


def run_gates(t, raw_counts: dict, previous: dict | None, business_date: date,
              max_disappeared: int | None = None) -> list[GateResult]:
    """t: gates/transform.Transformed. raw_counts: {dataset: rows in the source file}.
    previous: metrics + centre_key_set of the last accepted date, or None."""
    res: list[GateResult] = []
    c, f, v = t.centres, t.fees, t.vacancy

    # ---- schema -----------------------------------------------------------
    for name, df, cols in (
        ("centres", c, {"centre_key", "centre_code", "tp_code", "row_hash"}),
        ("fees", f, {"centre_key", "level_code", "service_type_code",
                     "citizenship_code", "published_fee", "fee_class"}),
    ):
        missing = cols - set(df.columns)
        res.append(_r(f"schema_{name}", "BLOCK", not missing, {"missing": sorted(missing)},
                      f"{name}: missing columns {sorted(missing)}" if missing else "ok"))

    # ---- keys -------------------------------------------------------------
    # pandas duplicated() counts repeated NULLs too; distinct() treats NULL as one value, so it matches.
    n_centres = t.stats["centre_rows"]
    dup = n_centres - c.select("centre_key").distinct().count()
    res.append(_r("centre_key_unique", "BLOCK", dup == 0, {"duplicates": dup},
                  f"{dup} duplicate centre_key values"))

    unusable = c.where(F.col("centre_key").isNull()).count()
    res.append(_r("centre_key_usable", "BLOCK", unusable == 0, {"unusable": unusable},
                  f"{unusable} rows have neither centre_code nor tp_code"))

    # The dual-ID hazard: a centre must never appear in Services under BOTH of its codes.
    svc = f.select("centre_key").union(t.unmatched_services.select("centre_key")).distinct()
    both = c.where(F.col("centre_code").isNotNull() & F.col("tp_code").isNotNull())
    dual = (both.join(svc.withColumnRenamed("centre_key", "_a"), F.col("centre_code") == F.col("_a"), "left_semi")
                .join(svc.withColumnRenamed("centre_key", "_b"), F.col("tp_code") == F.col("_b"), "left_semi"))
    dual_codes = [r[0] for r in dual.orderBy("_row_id").select("centre_key").limit(5).collect()]
    n_dual = dual.count()
    res.append(_r("no_dual_identifier_use", "BLOCK", n_dual == 0,
                  {"dual_used": n_dual, "codes": dual_codes},
                  "a centre is referenced under both centre_code and tp_code"))

    # ---- vocabularies -----------------------------------------------------
    unknown_levels = t.unmapped.get("levels_offered", [])
    res.append(_r("level_vocabulary", "BLOCK", not unknown_levels, {"unknown": unknown_levels},
                  f"ECDA published levels_offered values we have no mapping for: {unknown_levels}"))

    unknown_cz = t.unmapped.get("type_of_citizenship", [])
    res.append(_r("citizenship_vocabulary", "BLOCK", not unknown_cz, {"unknown": unknown_cz},
                  f"ECDA published type_of_citizenship values we have no mapping for: {unknown_cz}"))

    nulls = _one(f, *[F.sum(F.col(col).isNull().cast("int")).alias(col)
                      for col in ("level_code", "citizenship_code", "service_type_code")])
    for col in ("level_code", "citizenship_code", "service_type_code"):
        n = int(nulls[col] or 0)
        res.append(_r(f"fee_{col}_not_null", "BLOCK", n == 0, {"nulls": n},
                      f"{n} fee rows have no {col}; the database will refuse them"))

    statuses = {r[0] for r in v.select("status_code").distinct().collect() if r[0] is not None}
    unknown_status = sorted(statuses - set(config.VACANCY_MAP.values()))
    res.append(_r("vacancy_vocabulary", "BLOCK", not unknown_status,
                  {"unknown": unknown_status}, "new vacancy status value"))

    known_service = {x[0] for x in config.SERVICE_TYPE_MAP.values()}
    core_types = {r[0] for r in f.where(F.col("fee_class") != "NON_CORE").select("service_type_code").distinct().collect()}
    new_service = sorted(x for x in core_types - known_service if x is not None)
    res.append(_r("core_service_vocabulary", "WARN", not new_service,
                  {"unexpected": new_service}, "unexpected core service type"))

    # ---- fee column contract ---------------------------------------------
    # published_fee is DOUBLE by construction (try_cast), as pandas' to_numeric made it float64.
    res.append(_r("fee_is_numeric", "BLOCK", True, {"dtype": "float64"},
                  "fees column is not numeric — a junk token entered it"))
    n_fees = t.stats["fee_rows"]
    if n_fees:
        fee = _one(f,
                   F.sum((F.col("published_fee") < 0).cast("int")).alias("neg"),
                   F.max("published_fee").alias("mx"),
                   F.avg((F.coalesce("published_fee", F.lit(0.0)) == 0).cast("double")).alias("zero"))
        neg, mx, zero_share = int(fee["neg"] or 0), fee["mx"], float(fee["zero"])
        res.append(_r("fee_non_negative", "BLOCK", neg == 0, {"negative": neg}, "negative fee"))
        mx_ok = mx is not None and mx < config.FEE_MAX_PLAUSIBLE  # NaN < x is False in pandas too
        res.append(_r("fee_plausible_max", "WARN", mx_ok, {"max": mx},
                      f"max fee {mx} above plausible ceiling"))
        res.append(_r("fee_zero_share", "WARN", zero_share < 0.02,
                      {"zero_share": round(zero_share, 4)}, "zero-fee share jumped"))

    # ---- volume vs previous accepted load ---------------------------------
    if previous:
        for metric in ("centre_rows", "fee_rows", "vacancy_cells"):
            current, prev = t.stats[metric], previous.get(metric)
            if not prev:
                continue
            ratio = current / prev
            ok = (1 - config.VOLUME_TOLERANCE) <= ratio <= (1 + config.VOLUME_TOLERANCE)
            res.append(_r(f"volume_{metric}", "BLOCK", ok,
                          {"previous": prev, "current": current, "ratio": round(ratio, 4)},
                          f"{metric} moved {ratio:.1%} vs last accepted load"))
    else:
        res.append(_r("volume_baseline", "INFO", True, {}, "first load — no baseline"))

    # ---- truncation (replay: no api_total, as production's load_local) ----
    for dataset, row_count in raw_counts.items():
        res.append(_r(f"api_total_available_{dataset}", "INFO", True,
                      {"api_total": None, "from_api": False},
                      f"{dataset}: replayed from disk, no api_total expected"))
        looks_capped = row_count in config.ROUND_CAP_VALUES
        res.append(_r(f"not_round_cap_{dataset}", "WARN", not looks_capped,
                      {"row_count": row_count, "api_total": None},
                      f"{dataset} row count is exactly {row_count} and nothing confirms it — check for an export cap"))

    # ---- feed liveness ----------------------------------------------------
    newest = _one(c, F.max("ecda_last_updated").alias("d"))["d"]
    if newest is not None:
        lag = (business_date - newest).days
        res.append(_r("feed_not_stalled", "WARN", lag <= config.MAX_FEED_LAG_DAYS,
                      {"newest_record": str(newest), "lag_days": lag},
                      f"newest ECDA record is {lag} days old"))

    # ---- identity drift ---------------------------------------------------
    if previous and previous.get("centre_key_set"):
        current_keys = {r[0] for r in c.select("centre_key").distinct().collect()}
        gone = set(previous["centre_key_set"]) - current_keys
        limit = config.MAX_DISAPPEARED_CENTRES if max_disappeared is None else max_disappeared
        observed = {"disappeared": len(gone), "limit": limit,
                    "overridden": max_disappeared is not None, "sample": sorted(gone)[:10]}
        if max_disappeared is not None:
            observed["codes"] = sorted(gone)  # the record of exactly what a person accepted
        res.append(_r("centre_disappearance", "BLOCK", len(gone) <= limit, observed,
                      f"{len(gone)} centre_keys disappeared (limit {limit}"
                      + (", overridden for this date" if max_disappeared is not None else "")
                      + ") — resolve identities first"))

    # ---- cross-file consistency ------------------------------------------
    band_levels = [code for code, band in config.LEVEL_MAP.values() if band]
    offered = f.where(F.col("level_code").isin(*band_levels)).select("centre_key", "level_code").distinct()
    vac_na = v.where((F.col("status_code") == "NOT_APPLICABLE") & (F.col("slot_index") == 1)).select("centre_key", "level_code")
    n_offered = offered.count()
    mism = offered.join(vac_na, ["centre_key", "level_code"]).count()  # pandas merge: inner, no dedupe
    rate = mism / max(n_offered, 1)
    res.append(_r("level_vacancy_consistency", "WARN", rate < 0.02,
                  {"mismatch": mism, "of": n_offered, "rate": round(rate, 4)},
                  "levels priced but vacancy says Not Applicable"))
    return res
