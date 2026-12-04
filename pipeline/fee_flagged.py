"""Fee rows of accepted dates, with production's three implausible-fee flags as columns.

Port of _flag_implausible in the production transform (ecda/transform.py, commit f5a2ea2).
Production flags and never drops: a flagged fee still loads, and the flag goes to
exception_log as FEE_IMPLAUSIBLE. So here the flags are columns: fee_daily keeps every
row and counts flags with warn expectations, and quarantine lists the flagged rows.

  REMARKS_CONFESSION         remarks match CONFESSION_PATTERN (case-insensitive), any row
  HALF_DAY_EXCEEDS_FULL_DAY  a CORE half-day fee above the CORE full-day fee for the same
                             centre, level and citizenship (both published)
  OUTLIER_VS_PEERS           a CORE fee above 3x the median of its peers: same level,
                             service, citizenship and scheme. Peers must share the scheme:
                             fees are bimodal by scheme (AOP <= 610, unschemed median 1,750)
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

# gates/ecda_config.py CONFESSION_PATTERN; pandas str.contains(case=False) == (?i) here
CONFESSION_PATTERN = "(?i)wrong|incorrect|error|accident|duplicate|lumped|by mistake"
HALF_DAY = ("HALF_DAY_AM", "HALF_DAY_PM")
PEER = ["business_date", "level_code", "service_type_code", "citizenship_code", "scheme_code"]


@dp.temporary_view(comment="stg_fee for accepted dates + scheme_code + implausible-fee flags")
def fee_flagged():
    accepted = spark.read.table("accepted_dates")  # noqa: F821
    scheme = spark.read.table("centre_daily").select("business_date", "centre_key", "scheme_code")  # noqa: F821
    f = (spark.read.table("stg_fee")  # noqa: F821
         .join(accepted, "business_date", "left_semi")
         .join(scheme, ["business_date", "centre_key"], "left")
         .join(spark.read.table("centre_ids"), "centre_key", "left"))  # noqa: F821

    published_core = (F.col("fee_class") == "CORE") & ~F.col("fee_is_unknown")

    # HALF_DAY_EXCEEDS_FULL_DAY. Production pivots CORE rows with aggfunc=min; CORE rows are
    # unique per fee key, so the min over the cell is the FULL_DAY row's own fee.
    cell = Window.partitionBy("business_date", "centre_key", "level_code", "citizenship_code")
    f = f.withColumn("full_day_fee", F.min(
        F.when(published_core & (F.col("service_type_code") == "FULL_DAY"), F.col("published_fee"))).over(cell))

    # OUTLIER_VS_PEERS. percentile(x, 0.5) is exact and interpolates, like pandas median.
    # pandas groupby drops a NULL scheme_code group, so those rows are never outliers.
    medians = (f.where(published_core & F.col("scheme_code").isNotNull())
                .groupBy(*PEER).agg(F.expr("percentile(published_fee, 0.5)").alias("peer_median")))
    f = f.join(medians, PEER, "left")

    return (f
        .withColumn("flag_remarks_confession",
                    F.coalesce(F.col("remarks").rlike(CONFESSION_PATTERN), F.lit(False)))
        .withColumn("flag_half_day_exceeds_full_day", F.coalesce(
            published_core & F.col("service_type_code").isin(*HALF_DAY)
            & (F.col("published_fee") > F.col("full_day_fee")), F.lit(False)))
        .withColumn("flag_outlier_vs_peers", F.coalesce(
            published_core & (F.col("published_fee") > 3 * F.col("peer_median")), F.lit(False))))
