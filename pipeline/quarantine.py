"""silver.quarantine: what production writes to exception_log, one row per (entity, rule).

  FEE_IMPLAUSIBLE         a fee row broke one of the 3 rules in fee_flagged (one row per row
                          and rule). The row stays in fee_daily: production flags, never drops (D21)
  SERVICE_WITHOUT_CENTRE  fee rows whose centre_key is not in that day's centres file, one row
                          per code with {"service_rows": n}. Task 2 dropped them, as production
                          does, and staged them in stg_unmatched_service (D22; dates gated from
                          2026-12-04 on, not backfilled)
  AMBIGUOUS_RECODE        a new code matched a vanished one on (name, postal) but not one-to-one,
                          so identity minted a new centre instead of guessing (D24)

Same rule names and detail text as production, so phase 6 can compare it date by date
(compare JSON details parsed: Postgres jsonb prints {"service_rows": 75} with a space).
Not here yet: CENTRE_WITHOUT_SERVICE / CENTRE_REMOVED (need centre history, phase 4) and
INCIDENTAL_WITHOUT_CENTRE / UNRECOGNISED_LABEL (incidental charges aren't ported).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

COLUMNS = ["business_date", "exception_type", "rule", "centre_key", "centre_id", "level_code",
           "service_type_code", "citizenship_code", "detail", "fee_class", "published_fee", "_row_id"]


def _fee(col: str) -> F.Column:
    return F.col(col).cast("string")  # 1500.0 -> '1500.0', like Python's str(float)


def _shape(df: DataFrame) -> DataFrame:
    """Give every part the same columns; missing ones are typed NULLs."""
    types = {"centre_id": "bigint", "published_fee": "double", "_row_id": "bigint"}
    return df.select(*[F.col(c) if c in df.columns else F.lit(None).cast(types.get(c, "string")).alias(c)
                       for c in COLUMNS])


def _fee_implausible() -> DataFrame:
    f = spark.read.table("fee_flagged")  # noqa: F821 - runtime global
    rules = [
        ("flag_remarks_confession", "REMARKS_CONFESSION", F.substring("remarks", 1, 400)),  # load.py keeps 400
        ("flag_half_day_exceeds_full_day", "HALF_DAY_EXCEEDS_FULL_DAY",
         F.concat(F.col("service_type_code"), F.lit("="), _fee("published_fee"),
                  F.lit(" > FULL_DAY="), _fee("full_day_fee"))),
        ("flag_outlier_vs_peers", "OUTLIER_VS_PEERS", F.concat(F.lit("fee="), _fee("published_fee"))),
    ]
    parts = [f.where(F.col(flag)).select("*", F.lit(rule).alias("rule"), detail.alias("detail"))
             for flag, rule, detail in rules]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return _shape(out.withColumn("exception_type", F.lit("FEE_IMPLAUSIBLE")))


def _service_without_centre() -> DataFrame:
    accepted = spark.read.table("accepted_dates")  # noqa: F821
    return _shape(
        spark.read.table("stg_unmatched_service")  # noqa: F821
        .join(accepted, "business_date", "left_semi")
        .groupBy("business_date", "centre_key").agg(F.count("*").alias("service_rows"))
        .select("business_date", "centre_key",
                F.lit("SERVICE_WITHOUT_CENTRE").alias("exception_type"),
                F.lit("SERVICE_WITHOUT_CENTRE").alias("rule"),
                F.to_json(F.struct("service_rows")).alias("detail")))


def _ambiguous_recode() -> DataFrame:
    accepted = spark.read.table("accepted_dates")  # noqa: F821
    return _shape(
        spark.read.table("identity_exception")  # noqa: F821
        .join(accepted, "business_date", "left_semi")
        .select("business_date", "exception_type", F.col("exception_type").alias("rule"),
                F.col("entity_code").alias("centre_key"), "detail")
        .join(spark.read.table("centre_ids"), "centre_key", "left"))  # noqa: F821


@dp.materialized_view(comment="exception_log port: FEE_IMPLAUSIBLE, SERVICE_WITHOUT_CENTRE, AMBIGUOUS_RECODE",
                      cluster_by=["business_date"])
@dp.expect_or_fail("rule_named", "rule IS NOT NULL")
def quarantine():
    return _fee_implausible().unionByName(_service_without_centre()).unionByName(_ambiguous_recode())
