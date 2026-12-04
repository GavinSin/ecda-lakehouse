"""Runs the pipeline/ files on local Spark: no Databricks, no quota.

The Lakeflow runtime is replaced by a small stand-in for `pyspark.pipelines` that records
each dataset and its expectations. Datasets are then built in dependency order as temp
views over synthetic inputs, and every expectation is evaluated by hand.
Runs with or without Delta (see conftest.py).
"""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from datetime import date
from pathlib import Path

import pytest

PIPELINE = Path(__file__).resolve().parents[1] / "pipeline"
ORDER = ["accepted_dates", "centre_ids", "centre_daily", "vacancy_daily", "fee_flagged", "fee_daily",
         "quarantine"]
D1, D2, D3, D4 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3), date(2026, 12, 4)

# ---------------------------------------------------------------------------
# stand-in for `from pyspark import pipelines as dp`
# ---------------------------------------------------------------------------
DATASETS: dict[str, dict] = {}


def _dataset(kind):
    def deco(**_kw):
        def wrap(fn):
            DATASETS[fn.__name__] = {"kind": kind, "fn": fn, "expectations": getattr(fn, "_exp", [])}
            return fn
        return wrap
    return deco


def _expect(action, many=False):
    def deco(*args):
        rules = args[0] if many else {args[0]: args[1]}

        def wrap(fn):
            fn._exp = getattr(fn, "_exp", []) + [(name, cond, action) for name, cond in rules.items()]
            return fn
        return wrap
    return deco


dp = types.ModuleType("pyspark.pipelines")
dp.materialized_view = _dataset("materialized_view")
dp.temporary_view = _dataset("temporary_view")
dp.expect, dp.expect_or_drop, dp.expect_or_fail = _expect("warn"), _expect("drop"), _expect("fail")
dp.expect_all, dp.expect_all_or_drop, dp.expect_all_or_fail = (
    _expect("warn", True), _expect("drop", True), _expect("fail", True))


# ---------------------------------------------------------------------------
# synthetic inputs
#   D1 GATED + resolved by identity   -> in silver
#   D2 FAILED                          -> never staged
#   D3 staged, never marked GATED      -> left out (Task 2 crashed before GATED)
#   D4 GATED, identity not run yet     -> left out until identity_log has it
# ---------------------------------------------------------------------------
CENTRE_COLS = "centre_key STRING, centre_code STRING, centre_name STRING, is_provisional BOOLEAN, " \
              "scheme_code STRING, postal_code STRING, business_date DATE"
CENTRES = [
    ("A", "A", "Alpha", False, "AOP", "123456", D1),
    ("B", "B", "Beta", False, "NONE", "123457", D1),
    ("C", "C", "Gamma", False, "NONE", "123458", D1),
    ("D", "D", "Delta", False, "NONE", "123459", D1),
    ("E", "E", "Epsilon", False, None, "12345", D1),   # unknown scheme, 5-digit postal: both warn
    ("F", "F", "Zeta", False, "NONE", "123460", D1),
    ("G", "G", None, False, "NONE", "000000", D1),     # unnamed, placeholder postal: both warn
    ("A", "A", "Alpha", False, "AOP", "123456", D3),
    ("H", "H", "Eta", False, "NONE", "123462", D4),    # new code; identity hasn't run for D4
]
IDENTITY = [(k, i) for i, k in enumerate("ABCDEFG", start=1)]   # code -> centre_id; no H yet
FEE_COLS = "_row_id BIGINT, centre_key STRING, level_code STRING, service_type_code STRING, " \
           "citizenship_code STRING, published_fee DOUBLE, remarks STRING, fee_is_unknown BOOLEAN, " \
           "fee_class STRING, business_date DATE"
FEES = [
    # peer group (K1, FULL_DAY, SC, NONE): 1000 1100 1200 1300 5000 -> median 1200, 5000 > 3600
    (1, "B", "K1", "FULL_DAY", "SC", 1100.0, None, False, "CORE", D1),
    (2, "C", "K1", "FULL_DAY", "SC", 1200.0, None, False, "CORE", D1),
    (3, "D", "K1", "FULL_DAY", "SC", 1000.0, None, False, "CORE", D1),
    (4, "F", "K1", "FULL_DAY", "SC", 1300.0, None, False, "CORE", D1),
    (5, "G", "K1", "FULL_DAY", "SC", 5000.0, None, False, "CORE", D1),        # OUTLIER_VS_PEERS
    (6, "A", "K1", "FULL_DAY", "SC", 600.0, None, False, "CORE", D1),         # AOP: own peer group
    (7, "B", "K1", "HALF_DAY_AM", "SC", 1500.0, None, False, "CORE", D1),     # HALF_DAY > FULL_DAY 1100
    (8, "C", "K1", "HALF_DAY_PM", "SC", 500.0, None, False, "CORE", D1),      # below full day: fine
    (9, "C", "K1", "HALF_DAY_AM", "SC", 0.0, None, True, "CORE", D1),         # unpublished: never flagged
    (10, "B", "K1", "HALF_DAY_PM", "SC", 1400.0, "evening", False, "VARIANT", D1),  # not CORE: no flag
    (11, "D", "N1", "Enrichment", "SC", 50.0, "Fee entered By Mistake", False, "NON_CORE", D1),  # CONFESSION
    (12, "E", "K1", "FULL_DAY", "SC", 99999.0, None, False, "CORE", D1),      # NULL scheme: no outlier
    (13, "D", "N2", "FULL_DAY", "SPR", None, None, True, "CORE", D1),         # unknown fee: NULL is fine
    (1, "A", "K1", "FULL_DAY", "SC", 600.0, "wrong fee", False, "CORE", D3),  # D3 is not accepted
    (1, "H", "K1", "FULL_DAY", "SC", 900.0, "wrong fee", False, "CORE", D4),  # D4 not resolved yet
]
VAC_COLS = "centre_key STRING, level_code STRING, slot_index INT, status_code STRING, business_date DATE"
VACANCY = [("A", "K1", 1, "AVAILABLE", D1), ("B", "K1", 7, "FULL", D1), ("A", "K1", 1, "FULL", D3),
           ("H", "K1", 1, "FULL", D4)]
UNMATCHED_COLS = "_row_id BIGINT, centre_key STRING, level_code STRING, service_type_code STRING, " \
                 "citizenship_code STRING, published_fee DOUBLE, remarks STRING, business_date DATE"
UNMATCHED = [(20, "PT3190", "K1", "FULL_DAY", "SC", 900.0, None, D1),
             (21, "PT3190", "N1", "FULL_DAY", "SC", 950.0, None, D1),
             (22, "TP1360", "K1", "FULL_DAY", "SC", 800.0, None, D1),
             (20, "PT3190", "K1", "FULL_DAY", "SC", 900.0, None, D3)]
AMBIGUOUS_DETAIL = json.dumps({"centre_name": "Gamma", "postal_code": "123458", "arriving_codes": 2,
                               "departing_codes": 2, "resolution": "treated as a new centre; history not linked"})
IDENTITY_EXCEPTIONS = [(D1, "AMBIGUOUS_RECODE", "C", AMBIGUOUS_DETAIL)]


@pytest.fixture(scope="module")
def built(spark):
    views = {
        "snapshot": ([(D1, "GATED"), (D2, "FAILED"), (D4, "GATED")], "business_date DATE, status STRING"),
        "identity_log": ([(D1,)], "business_date DATE"),
        "centre_identity": (IDENTITY, "code STRING, centre_id BIGINT"),
        "stg_centre": (CENTRES, CENTRE_COLS),
        "stg_fee": (FEES, FEE_COLS),
        "stg_vacancy": (VACANCY, VAC_COLS),
        "stg_unmatched_service": (UNMATCHED, UNMATCHED_COLS),
        "identity_exception": (IDENTITY_EXCEPTIONS,
                               "business_date DATE, exception_type STRING, entity_code STRING, detail STRING"),
    }
    for name, (rows, schema) in views.items():
        spark.createDataFrame(rows, schema).createOrReplaceTempView(name)

    sys.modules["pyspark.pipelines"] = dp
    import pyspark
    pyspark.pipelines = dp
    DATASETS.clear()
    for f in sorted(PIPELINE.glob("*.py")):
        spec = importlib.util.spec_from_file_location(f"pipeline_{f.stem}", f)
        mod = importlib.util.module_from_spec(spec)
        mod.spark = spark  # the pipeline runtime provides `spark` as a global
        spec.loader.exec_module(mod)
    assert sorted(DATASETS) == sorted(ORDER), "a pipeline file was added or renamed: update ORDER"

    out = {}
    for name in ORDER:
        df = DATASETS[name]["fn"]()
        df.createOrReplaceTempView(name)
        out[name] = df
    violations = {(name, exp): out[name].where(f"NOT coalesce(({cond}), false)").count()
                  for name in ORDER for exp, cond, _ in DATASETS[name]["expectations"]}
    return out, violations


def test_only_accepted_and_resolved_dates(built):
    out, _ = built
    for name in ("centre_daily", "fee_daily", "vacancy_daily", "quarantine"):
        dates = {r[0] for r in out[name].select("business_date").distinct().collect()}
        assert dates == {D1}, name  # not D3 (never GATED), not D4 (identity not run yet)


def test_centre_id_attached(built):
    out, _ = built
    ids = {r.centre_key: r.centre_id for r in out["centre_daily"].collect()}
    assert ids == dict(IDENTITY)
    assert out["fee_daily"].where("centre_id IS NULL").count() == 0


def test_fee_daily_keeps_every_row(built):
    out, _ = built
    assert out["fee_daily"].count() == 13  # flagged rows are kept, as in production
    assert not {"scheme_code", "full_day_fee", "peer_median"} & set(out["fee_daily"].columns)


def test_quarantine_rows(built):
    out, _ = built
    got = sorted((r.exception_type, r.rule, r.centre_key, r.level_code, r.service_type_code, r.detail)
                 for r in out["quarantine"].collect())
    assert got == sorted([
        ("FEE_IMPLAUSIBLE", "OUTLIER_VS_PEERS", "G", "K1", "FULL_DAY", "fee=5000.0"),
        ("FEE_IMPLAUSIBLE", "HALF_DAY_EXCEEDS_FULL_DAY", "B", "K1", "HALF_DAY_AM",
         "HALF_DAY_AM=1500.0 > FULL_DAY=1100.0"),
        ("FEE_IMPLAUSIBLE", "REMARKS_CONFESSION", "D", "N1", "Enrichment", "Fee entered By Mistake"),
        ("SERVICE_WITHOUT_CENTRE", "SERVICE_WITHOUT_CENTRE", "PT3190", None, None, '{"service_rows":2}'),
        ("SERVICE_WITHOUT_CENTRE", "SERVICE_WITHOUT_CENTRE", "TP1360", None, None, '{"service_rows":1}'),
        ("AMBIGUOUS_RECODE", "AMBIGUOUS_RECODE", "C", None, None, AMBIGUOUS_DETAIL),
    ])
    ids = {(r.exception_type, r.centre_key): r.centre_id for r in out["quarantine"].collect()}
    assert ids[("AMBIGUOUS_RECODE", "C")] == 3 and ids[("SERVICE_WITHOUT_CENTRE", "PT3190")] is None


def test_fail_expectations_pass(built):
    _, violations = built
    fails = {k: v for k, v in violations.items()
             if any(e[0] == k[1] and e[2] == "fail" for e in DATASETS[k[0]]["expectations"])}
    assert fails and all(v == 0 for v in fails.values()), fails


def test_warn_expectation_counts(built):
    _, violations = built
    assert violations[("centre_daily", "scheme_known")] == 1
    assert violations[("centre_daily", "postal_code_valid")] == 2       # E: 5 digits, G: 000000
    assert violations[("centre_daily", "centre_name_present")] == 1     # G: no name
    assert violations[("fee_daily", "fee_plausible_max")] == 1
    assert violations[("fee_daily", "core_service_known")] == 0
    assert violations[("fee_daily", "not_remarks_confession")] == 1
    assert violations[("fee_daily", "not_half_day_exceeds_full_day")] == 1
    assert violations[("fee_daily", "not_outlier_vs_peers")] == 1


def test_missing_centre_id_fails_loudly(built, spark):
    """If a date's code had no centre_id, the LEFT join keeps the row and the FAIL expectation
    catches it, instead of an inner join silently dropping it."""
    cond = {e[0]: e[1] for e in DATASETS["centre_daily"]["expectations"]}["centre_id_resolved"]
    row = spark.createDataFrame([("H", None)], "centre_key STRING, centre_id BIGINT")
    assert row.where(f"NOT coalesce(({cond}), false)").count() == 1


def test_fail_expectation_catches_bad_row(built, spark):
    cond = {e[0]: e[1] for e in DATASETS["vacancy_daily"]["expectations"]}["vacancy_status_known"]
    bad = spark.createDataFrame([("A", "K1", 1, "WAITLIST", D1)], VAC_COLS)
    assert bad.where(f"NOT coalesce(({cond}), false)").count() == 1
