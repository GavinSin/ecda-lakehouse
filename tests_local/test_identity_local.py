"""identity/run.py against local Delta tables: production's resolve_identity rules, rerun
safety and the collision stop. Needs delta-spark, so run in WSL/Linux (see conftest.py).

Scenario (codes: TPn = provisional tp_code, PTn = licensed centre_code):
  E0 FAILED  never resolved
  E1         PT2, TP1 Sun, TP3 + TP4 two Chain siblings at one block, TP5 (no name), TP6 (no postal)
  E2         TP1 -> PT1             one-to-one on (Sun, 100001): linked, keeps its history
             TP3, TP4 -> PT3, PT4   two in, two out on (Chain, 100003): ambiguous, minted, logged
             TP5 -> TP7 (no name), TP6 -> TP8 (no postal): NULL never matches, minted, not logged
             PT9                    brand new
  E3         PX looks like TP1's centre (Sun, 100001) while PT1 is still listed -> collision, stop
"""

from __future__ import annotations

import importlib.util
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("delta")

_spec = importlib.util.spec_from_file_location(
    "identity_run", Path(__file__).resolve().parents[1] / "identity" / "run.py")
identity = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(identity)

E0, E1, E2, E3 = (date(2026, 11, d) for d in (1, 2, 3, 4))
SCHEMA = "silver_identity_test"
CENTRE_COLS = "centre_key STRING, centre_code STRING, centre_name STRING, postal_code STRING, business_date DATE"
DAY = {
    E1: [("PT2", "PT2", "Moon", "100002"), ("TP1", None, "Sun", "100001"),
         ("TP3", None, "Chain", "100003"), ("TP4", None, "Chain", "100003"),
         ("TP5", None, None, "000000"), ("TP6", None, "Star", None)],
    E2: [("PT2", "PT2", "Moon", "100002"), ("PT1", "PT1", "Sun", "100001"),
         ("PT3", "PT3", "Chain", "100003"), ("PT4", "PT4", "Chain", "100003"),
         ("TP7", None, None, "000000"), ("TP8", None, "Star", None), ("PT9", "PT9", "Nova", "100009")],
    E3: [("PT2", "PT2", "Moon", "100002"), ("PT1", "PT1", "Sun", "100001"), ("PX", "PX", "Sun", "100001")],
}


def _identity_rows(spark):
    return sorted(tuple(r) for r in spark.table(f"spark_catalog.{SCHEMA}.centre_identity")
                  .select("code", "centre_id", "code_type", "linked_reason", "first_seen_date").collect())


def _exceptions(spark):
    return sorted(tuple(r) for r in spark.table(f"spark_catalog.{SCHEMA}.identity_exception").collect())


@pytest.fixture(scope="module")
def ctx(spark):
    spark.sql(f"DROP SCHEMA IF EXISTS spark_catalog.{SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA spark_catalog.{SCHEMA}")
    c = identity.Ctx(spark, "spark_catalog", SCHEMA)
    spark.createDataFrame([(E0, "FAILED"), (E1, "GATED"), (E2, "PASSED")],
                          "business_date DATE, status STRING").write.saveAsTable(c.t("snapshot"))
    rows = [(*r, d) for d in (E1, E2) for r in DAY[d]]
    spark.createDataFrame(rows, CENTRE_COLS).write.saveAsTable(c.t("stg_centre"))
    return c


@pytest.fixture(scope="module")
def first_run(ctx):
    return identity.run(ctx)


def test_queue_skips_failed_and_goes_oldest_first(first_run):
    assert [d for d, _ in first_run] == [E1, E2]


def test_rules(first_run, spark):
    ids = {code: cid for code, cid, *_ in _identity_rows(spark)}
    reasons = {code: reason for code, _, _, reason, _ in _identity_rows(spark)}
    # E1: everything minted in code order
    assert [ids[c] for c in ("PT2", "TP1", "TP3", "TP4", "TP5", "TP6")] == [1, 2, 3, 4, 5, 6]
    # E2: the clean recode keeps TP1's centre_id
    assert ids["PT1"] == ids["TP1"] == 2 and reasons["PT1"] == "RECODED_FROM:TP1"
    # siblings, NULL name, NULL postal and the brand-new code are all minted
    assert [ids[c] for c in ("PT3", "PT4", "PT9", "TP7", "TP8")] == [7, 8, 9, 10, 11]
    assert all(reasons[c] == "NEW" for c in ("PT3", "PT4", "PT9", "TP7", "TP8"))
    assert dict(first_run)[E2] == {"minted": 5, "recoded": 1, "ambiguous": 2}


def test_ambiguous_logged(first_run, spark):
    exc = _exceptions(spark)
    assert [(d, t, code) for d, t, code, _ in exc] == [(E2, "AMBIGUOUS_RECODE", "PT3"),
                                                       (E2, "AMBIGUOUS_RECODE", "PT4")]
    assert '"arriving_codes":2' in exc[0][3] and '"departing_codes":2' in exc[0][3]


def test_rerun_changes_nothing(first_run, ctx, spark):
    """A crash after the MERGE but before identity_log: the date is redone, same answer."""
    before = (_identity_rows(spark), _exceptions(spark))
    spark.sql(f"DELETE FROM {ctx.t('identity_log')} WHERE business_date = DATE'{E2}'")
    again = identity.run(ctx)
    assert [d for d, _ in again] == [E2]
    assert (_identity_rows(spark), _exceptions(spark)) == before


def test_collision_stops_and_writes_nothing(first_run, ctx, spark):
    """Production's behaviour, reproduced: TP1 is an old code of a centre still listed (as PT1),
    so it counts as 'gone' and a look-alike new code PX links to it -> two codes, one centre_id."""
    spark.createDataFrame([(*r, E3) for r in DAY[E3]], CENTRE_COLS).write.mode("append").saveAsTable(ctx.t("stg_centre"))
    spark.createDataFrame([(E3, "GATED")], "business_date DATE, status STRING") \
        .write.mode("append").saveAsTable(ctx.t("snapshot"))
    before = _identity_rows(spark)
    with pytest.raises(identity.IdentityCollision, match="PT1, PX"):
        identity.run(ctx)
    assert _identity_rows(spark) == before
    assert spark.table(ctx.t("identity_log")).where(f"business_date = DATE'{E3}'").count() == 0
