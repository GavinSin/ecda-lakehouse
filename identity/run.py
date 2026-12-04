"""Task 3, identity: give every centre code a permanent centre_id (D24).

Port of production's resolve_identity (ecda/load.py, commit f5a2ea2). Nothing here is
about children: a "recode" is a CENTRE's code changing. A provisional centre is listed
under a tp_code until ECDA licenses it, then under its new centre_code. To a naive loader
that looks like one centre closing and another opening, which orphans its history.
silver.centre_identity maps every code ever seen to one centre_id, so history carries on.

Per accepted date (GATED/PASSED in silver.snapshot), oldest first, after the last date in
silver.identity_log:
  1. new codes   today's codes never seen before
  2. gone codes  codes of centres present on the previous resolved date that are absent
                 today, with that centre's name and postal code (production reads them
                 from its centre table, which holds the previous load's values)
  3. link        a new code to a gone code with the same (centre_name, postal_code), but
                 ONLY when exactly one code arrives and exactly one departs for that pair.
                 Chains run several centres under one name at one block; a many-to-many
                 match once merged two real preschools (production, 15 Sep 2026)
  4. NULL name or postal code never matches: it is not evidence of identity
  5. ambiguous   a new code that matches a gone code but not one-to-one is minted as a new
                 centre and logged AMBIGUOUS_RECODE (losing a link is recoverable; merging
                 two centres is not)
  6. mint        every other new code gets a fresh centre_id
  7. refuse      if two of today's codes resolve to one centre_id, stop: the load would merge
                 distinct centres

Rerun-safe: the decisions for date d use only identity rows first seen BEFORE d, so running
the same date again computes the same answer (the same minted ids too), and the MERGE then
changes nothing. The date is recorded in identity_log last, so a crash part-way simply
redoes it. The pipeline only reads dates listed in identity_log.

Testing: tests_local/test_identity_local.py runs this against local Delta tables.
"""

from __future__ import annotations

import argparse
import json
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

DDL = {
    "centre_identity": "code STRING, centre_id BIGINT, code_type STRING, linked_reason STRING, "
                       "first_seen_date DATE, last_seen_date DATE",
    "identity_exception": "business_date DATE, exception_type STRING, entity_code STRING, detail STRING",
    "identity_log": "business_date DATE, minted INT, recoded INT, ambiguous INT, resolved_at TIMESTAMP",
}
MATCH = ["centre_name", "postal_code"]


class IdentityCollision(RuntimeError):
    """Two of one date's codes resolve to the same centre_id."""


class Ctx:
    def __init__(self, spark: SparkSession, catalog: str, schema: str):
        self.spark, self.catalog, self.schema = spark, catalog, schema

    def t(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


def ensure_tables(ctx: Ctx) -> None:
    for name, cols in DDL.items():
        ctx.spark.sql(f"CREATE TABLE IF NOT EXISTS {ctx.t(name)} ({cols})")


def queue(ctx: Ctx) -> list[date]:
    """Accepted dates after the last resolved one, oldest first (forward-only, like gates)."""
    last = ctx.spark.table(ctx.t("identity_log")).agg(F.max("business_date")).first()[0]
    dates = (ctx.spark.table(ctx.t("snapshot")).where("status IN ('GATED', 'PASSED')")
             .select("business_date").distinct().collect())
    return sorted(r[0] for r in dates if last is None or r[0] > last)


def _centres_on(ctx: Ctx, d: date) -> DataFrame:
    return (ctx.spark.table(ctx.t("stg_centre")).where(F.col("business_date") == F.lit(d))
            .where(F.col("centre_key").isNotNull())
            .select("centre_key", "centre_code", *MATCH).dropDuplicates(["centre_key"]))


def resolve(ctx: Ctx, d: date) -> dict:
    """Decide every code of date d. Pure: reads only, writes nothing."""
    known = ctx.spark.table(ctx.t("centre_identity")).where(F.col("first_seen_date") < F.lit(d))
    today = _centres_on(ctx, d)

    # 1. new codes
    new = (today.join(known.select(F.col("code").alias("centre_key")), "centre_key", "left_anti")
           .withColumn("code_type", F.when(F.col("centre_code").isNotNull(), "centre_code")
                       .otherwise("tp_code")))

    # 2. gone codes: every known code of a centre present on the previous resolved date,
    #    absent today, carrying that centre's previous name and postal code
    prev = (ctx.spark.table(ctx.t("identity_log")).where(F.col("business_date") < F.lit(d))
            .agg(F.max("business_date")).first()[0])
    if prev is None:
        gone = ctx.spark.createDataFrame([], "code STRING, centre_id BIGINT, centre_name STRING, "
                                             "postal_code STRING")
    else:
        active = (_centres_on(ctx, prev)
                  .join(known.select(F.col("code").alias("centre_key"), "centre_id"), "centre_key")
                  .select("centre_id", *MATCH))
        gone = (known.select("code", "centre_id").join(active, "centre_id")
                .join(today.select(F.col("centre_key").alias("code")), "code", "left_anti"))

    # 3 + 4. one-to-one links on non-NULL (name, postal)
    def one_per_pair(df: DataFrame, code_col: str, extra: str) -> DataFrame:
        return (df.where(F.col("centre_name").isNotNull() & F.col("postal_code").isNotNull())
                .groupBy(*MATCH)
                .agg(F.count("*").alias("n"), F.min(code_col).alias(code_col), F.min(extra).alias(extra))
                .where("n = 1").drop("n"))

    links = (one_per_pair(new, "centre_key", "code_type")
             .join(one_per_pair(gone, "code", "centre_id"), MATCH)
             .select("centre_key", "centre_id",
                     F.concat(F.lit("RECODED_FROM:"), F.col("code")).alias("linked_reason")))

    # 5. ambiguous: matches a gone code on (name, postal) but was not linked
    arriving = new.groupBy(*MATCH).agg(F.count("*").alias("arriving_codes"))
    departing = gone.groupBy(*MATCH).agg(F.count("*").alias("departing_codes"))
    ambiguous = (new.join(departing, MATCH)  # equality: NULL never joins
                 .join(links.select("centre_key"), "centre_key", "left_anti")
                 .join(arriving, MATCH)
                 .select(F.lit(d).alias("business_date"), F.lit("AMBIGUOUS_RECODE").alias("exception_type"),
                         F.col("centre_key").alias("entity_code"),
                         F.to_json(F.struct(
                             *MATCH, "arriving_codes", "departing_codes",
                             F.lit("treated as a new centre; history not linked").alias("resolution")))
                         .alias("detail")))

    # 6. mint the rest, in code order, after the highest id known before this date
    max_id = known.agg(F.max("centre_id")).first()[0] or 0
    minted = (new.join(links.select("centre_key"), "centre_key", "left_anti")
              .withColumn("centre_id", F.lit(max_id) + F.row_number().over(Window.orderBy("centre_key")))
              .withColumn("linked_reason", F.lit("NEW")))

    decisions = (links.join(new.select("centre_key", "code_type"), "centre_key")
                 .unionByName(minted.select("centre_key", "centre_id", "code_type", "linked_reason")))

    # 7. refuse a merge of distinct centres
    resolved = (today.select("centre_key")
                .join(known.select(F.col("code").alias("centre_key"), "centre_id"), "centre_key", "left")
                .join(decisions.select("centre_key", F.col("centre_id").alias("_new")), "centre_key", "left")
                .select("centre_key", F.coalesce("centre_id", "_new").alias("centre_id")))
    collisions = (resolved.groupBy("centre_id").agg(F.sort_array(F.collect_list("centre_key")).alias("codes"))
                  .where(F.size("codes") > 1).orderBy("centre_id").limit(20).collect())
    if collisions:
        detail = "; ".join(f"centre_id {r['centre_id']}: {', '.join(r['codes'])}" for r in collisions)
        raise IdentityCollision(
            f"{d}: {len(collisions)} centre_id(s) claimed by more than one code; the load would merge "
            f"distinct centres. {detail}. Almost always a bad recode link: inspect centre_identity for "
            f"that centre_id and delete the wrong code; it is then minted as a new centre.")

    stats = {"minted": minted.count(), "recoded": links.count(), "ambiguous": ambiguous.count()}
    return {"today": today, "decisions": decisions, "ambiguous": ambiguous, "stats": stats}


def apply(ctx: Ctx, d: date, r: dict) -> None:
    """Write one date: exceptions, then the identity MERGE, then the log entry (last)."""
    spark = ctx.spark
    spark.sql(f"DELETE FROM {ctx.t('identity_exception')} WHERE business_date = DATE'{d}'")
    r["ambiguous"].write.mode("append").saveAsTable(ctx.t("identity_exception"))

    (r["today"].select(F.col("centre_key").alias("code"))
        .join(r["decisions"].withColumnRenamed("centre_key", "code"), "code", "left")
        .createOrReplaceTempView("_identity_today"))
    # Matched: a known code seen again (or this date's own insert, on a rerun): only
    # last_seen_date moves. Not matched: a new code, linked or minted.
    spark.sql(f"""
        MERGE INTO {ctx.t('centre_identity')} i
        USING _identity_today s ON i.code = s.code
        WHEN MATCHED THEN UPDATE SET last_seen_date = DATE'{d}'
        WHEN NOT MATCHED THEN INSERT (code, centre_id, code_type, linked_reason, first_seen_date, last_seen_date)
          VALUES (s.code, s.centre_id, s.code_type, s.linked_reason, DATE'{d}', DATE'{d}')""")

    s = r["stats"]
    spark.sql(f"DELETE FROM {ctx.t('identity_log')} WHERE business_date = DATE'{d}'")
    (spark.createDataFrame([(d, s["minted"], s["recoded"], s["ambiguous"])],
                           "business_date DATE, minted INT, recoded INT, ambiguous INT")
        .withColumn("resolved_at", F.current_timestamp())
        .write.mode("append").saveAsTable(ctx.t("identity_log")))


def run(ctx: Ctx, max_dates: int | None = None) -> list[tuple[date, dict]]:
    ensure_tables(ctx)
    done = []
    for d in queue(ctx)[:max_dates]:
        r = resolve(ctx, d)
        apply(ctx, d, r)
        print(f"{d}: {json.dumps(r['stats'])}")
        done.append((d, r["stats"]))
    print(f"resolved {len(done)} date(s)")
    return done


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="workspace")
    p.add_argument("--silver-schema", default="silver")
    p.add_argument("--max-dates", type=int, default=None, help="default: every queued date")
    a = p.parse_args()
    # An IdentityCollision fails the task on purpose. Retrying gives the same answer (the
    # inputs don't change), so the run fails and the failure email names the codes.
    run(Ctx(SparkSession.builder.getOrCreate(), a.catalog, a.silver_schema), a.max_dates)


if __name__ == "__main__":
    main()
