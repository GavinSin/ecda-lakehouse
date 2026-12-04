"""Task 2: transform and gate each new business date, oldest first.

For every date in the volume that has a _DONE marker and is newer than the last
date already decided (GATED, PASSED or FAILED in silver.snapshot):
  1. datasets_present, then transform (gates/transform.py) and all gates (gates/gates.py)
  2. write the gate results to silver.dq_check
  3. passed  -> typed staging tables (silver.stg_centre / stg_vacancy / stg_fee, and
                stg_unmatched_service: fee rows whose centre is not in the centres file,
                which production drops and logs as SERVICE_WITHOUT_CENTRE; D22),
                silver.load_metric, snapshot status GATED
     blocked -> snapshot status FAILED; silver is not touched for that date
A FAILED date is skipped for good, like production: the next date is compared
with the last accepted one. Every write for a date is replaced on a rerun, so a
crash midway is safe: the date is simply processed again.

A blocked date does not fail this task; gates/check.py, the last task, fails the run
(a retry of this task would otherwise gate the next batch and hide the failure).

Testing: --dates 2026-12-01,2026-12-02 --silver-schema silver_test bypasses the
queue and writes to a scratch schema.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date

from databricks.sdk.runtime import dbutils
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _HERE = os.getcwd()
sys.path.insert(0, _HERE)

import gates  # noqa: E402
from transform import transform_date  # noqa: E402


DDL = {
    "snapshot": "business_date DATE, status STRING, decided_at TIMESTAMP, published_at TIMESTAMP, notes STRING",
    "dq_check": "business_date DATE, gate_name STRING, severity STRING, passed BOOLEAN, observed STRING, "
                "message STRING, checked_at TIMESTAMP",
    "load_metric": "business_date DATE, metric STRING, value DOUBLE",
    "gate_override": "business_date DATE, gate_name STRING, max_allowed INT, accepted_codes ARRAY<STRING>, "
                     "reason STRING, approved_on DATE",
    # D22. Created up front (not on first write) because the pipeline reads it, and dates
    # gated before 2026-12-04 never wrote it. Column order = UNMATCHED_COLS + business_date.
    "stg_unmatched_service": "_row_id BIGINT, centre_key STRING, level_code STRING, service_type_code STRING, "
                             "citizenship_code STRING, published_fee DOUBLE, remarks STRING, business_date DATE",
}
UNMATCHED_COLS = ["_row_id", "centre_key", "level_code", "service_type_code", "citizenship_code",
                  "published_fee", "remarks"]


class Ctx:
    def __init__(self, spark: SparkSession, catalog: str, schema: str):
        self.spark, self.catalog, self.schema = spark, catalog, schema

    def t(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"

    def sql(self, q: str, **args):
        return self.spark.sql(q, args=args or None)


def ensure_tables(ctx: Ctx) -> None:
    ctx.sql(f"CREATE SCHEMA IF NOT EXISTS {ctx.catalog}.{ctx.schema}")
    for name, cols in DDL.items():
        ctx.sql(f"CREATE TABLE IF NOT EXISTS {ctx.t(name)} ({cols})")


def sync_overrides(ctx: Ctx) -> None:
    """gates/overrides.json is the reviewed source; the table is what the gates read."""
    with open(os.path.join(_HERE, "overrides.json"), encoding="utf-8") as fh:
        rows = json.load(fh)
    if not rows:
        return
    df = ctx.spark.createDataFrame(
        [(date.fromisoformat(r["business_date"]), r["gate_name"], int(r["max_allowed"]),
          r.get("accepted_codes", []), r["reason"], date.fromisoformat(r["approved_on"])) for r in rows],
        DDL["gate_override"],
    )
    df.createOrReplaceTempView("_overrides")
    ctx.sql(f"""MERGE INTO {ctx.t('gate_override')} o USING _overrides s
                ON o.business_date = s.business_date AND o.gate_name = s.gate_name
                WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")


def done_dates(catalog: str) -> dict[date, set[str]]:
    """Dates whose push finished (_DONE exists), with the files _DONE lists."""
    root = f"/Volumes/{catalog}/raw/ecda"
    out = {}
    for entry in dbutils.fs.ls(root):
        name = entry.name.rstrip("/")
        try:
            d = date.fromisoformat(name)
        except ValueError:
            continue
        try:
            listing = dbutils.fs.head(f"{root}/{name}/_DONE", 65536)
        except Exception:  # noqa: BLE001 - no _DONE yet: the push is still running or failed
            continue
        out[d] = {line.split("\t")[0].removesuffix(".csv.gz") for line in listing.splitlines() if line.strip()}
    return out


def queue(ctx: Ctx, done: dict[date, set[str]], max_dates: int) -> list[date]:
    last = ctx.sql(f"SELECT max(business_date) d FROM {ctx.t('snapshot')} "
                   "WHERE status IN ('GATED','PASSED','FAILED')").first()["d"]
    return [d for d in sorted(done) if last is None or d > last][:max_dates]


def previous_metrics(ctx: Ctx, before: date) -> dict | None:
    """Metrics and centre keys of the last ACCEPTED date (GATED or PASSED) before this one."""
    row = ctx.sql(f"SELECT max(business_date) d FROM {ctx.t('snapshot')} "
                  "WHERE status IN ('GATED','PASSED') AND business_date < :d", d=before).first()
    if row["d"] is None:
        return None
    prev = row["d"]
    out = {r["metric"]: r["value"] for r in
           ctx.sql(f"SELECT metric, value FROM {ctx.t('load_metric')} WHERE business_date = :d", d=prev).collect()}
    # Production reads the active centres from its centre table; here, the keys accepted on that date.
    out["centre_key_set"] = [r[0] for r in ctx.sql(
        f"SELECT DISTINCT centre_key FROM {ctx.t('stg_centre')} WHERE business_date = :d AND centre_key IS NOT NULL",
        d=prev).collect()]
    return out


def override_for(ctx: Ctx, d: date, gate_name: str) -> int | None:
    row = ctx.sql(f"SELECT max_allowed FROM {ctx.t('gate_override')} WHERE business_date = :d AND gate_name = :g",
                  d=d, g=gate_name).first()
    return None if row is None else int(row["max_allowed"])


def raw_counts(ctx: Ctx, d: date, present: set[str]) -> dict[str, int]:
    return {ds: ctx.spark.table(f"{ctx.catalog}.bronze.{ds}_raw").where(F.col("_business_date") == d).count()
            for ds in ("centres", "services", "incidental") if ds in present}


def replace_for_date(ctx: Ctx, df, table: str, d: date) -> None:
    df = df.withColumn("business_date", F.lit(d))
    if ctx.spark.catalog.tableExists(ctx.t(table)):
        (df.write.mode("overwrite").option("replaceWhere", f"business_date = '{d.isoformat()}'")
           .saveAsTable(ctx.t(table)))
    else:
        df.write.saveAsTable(ctx.t(table))


def set_status(ctx: Ctx, d: date, status: str, notes: str) -> None:
    ctx.sql(f"""MERGE INTO {ctx.t('snapshot')} s
                USING (SELECT :d business_date, :st status, current_timestamp() decided_at, :n notes) n
                ON s.business_date = n.business_date
                WHEN MATCHED THEN UPDATE SET status = n.status, decided_at = n.decided_at, notes = n.notes
                WHEN NOT MATCHED THEN INSERT (business_date, status, decided_at, notes)
                  VALUES (n.business_date, n.status, n.decided_at, n.notes)""", d=d, st=status, n=notes[:2000])


def record_gates(ctx: Ctx, d: date, results: list) -> None:
    ctx.sql(f"DELETE FROM {ctx.t('dq_check')} WHERE business_date = :d", d=d)
    rows = [(d, r.name, r.severity, r.passed, json.dumps(r.observed, default=str), r.message) for r in results]
    (ctx.spark.createDataFrame(rows, "business_date DATE, gate_name STRING, severity STRING, passed BOOLEAN, "
                                     "observed STRING, message STRING")
        .withColumn("checked_at", F.current_timestamp())
        .write.mode("append").saveAsTable(ctx.t("dq_check")))


def log_results(d: date, results: list) -> None:
    for r in results:
        flag = "PASS" if r.passed else ("FAIL" if r.severity != "BLOCK" else "BLOCKED")
        print(f"  {d} [{r.severity}] {r.name} {flag} {json.dumps(r.observed, default=str)[:300]}")


def process(ctx: Ctx, d: date, present: set[str]) -> bool:
    """Gate one date. Returns True if it passed."""
    first = gates.datasets_present(present)
    if not first.passed:
        results = [first]
        record_gates(ctx, d, results)
        log_results(d, results)
        set_status(ctx, d, "FAILED", "blocking gates failed: datasets_present")
        return False

    t = transform_date(ctx.spark, ctx.catalog, d.isoformat())
    results = [first] + gates.run_gates(
        t, raw_counts(ctx, d, present), previous_metrics(ctx, d), d,
        max_disappeared=override_for(ctx, d, "centre_disappearance"))
    record_gates(ctx, d, results)
    log_results(d, results)

    blocked = [r.name for r in results if r.severity == "BLOCK" and not r.passed]
    if blocked:
        set_status(ctx, d, "FAILED", "blocking gates failed: " + ", ".join(blocked))
        return False

    replace_for_date(ctx, t.centres, "stg_centre", d)
    replace_for_date(ctx, t.vacancy, "stg_vacancy", d)
    replace_for_date(ctx, t.fees, "stg_fee", d)
    replace_for_date(ctx, t.unmatched_services.select(*UNMATCHED_COLS), "stg_unmatched_service", d)
    ctx.sql(f"DELETE FROM {ctx.t('load_metric')} WHERE business_date = :d", d=d)
    (ctx.spark.createDataFrame([(d, k, float(v)) for k, v in t.stats.items()], DDL["load_metric"])
        .write.mode("append").saveAsTable(ctx.t("load_metric")))
    set_status(ctx, d, "GATED", "")  # last: until this commits, a rerun redoes the whole date
    return True


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="workspace")
    p.add_argument("--silver-schema", default="silver")
    p.add_argument("--max-dates", type=int, default=15)
    p.add_argument("--dates", help="testing only: comma-separated dates, bypassing the queue")
    a = p.parse_args()

    ctx = Ctx(SparkSession.builder.getOrCreate(), a.catalog, a.silver_schema)
    ensure_tables(ctx)
    sync_overrides(ctx)

    done = done_dates(a.catalog)
    todo = [date.fromisoformat(x) for x in a.dates.split(",")] if a.dates else queue(ctx, done, a.max_dates)
    print(f"dates to gate: {[str(d) for d in todo]}")

    failed = []
    for d in todo:
        ok = process(ctx, d, done.get(d, set()))
        print(f"{d}: {'GATED' if ok else 'FAILED'}")
        if not ok:
            failed.append(str(d))

    # A blocked date does NOT fail this task: gates/check.py fails the run instead.
    # Failing here let serverless retry the task, and the retry gated the next batch
    # and turned the run green (2026-12-03).
    print(f"gated {len(todo) - len(failed)}, blocked {len(failed)}: {failed}")


if __name__ == "__main__":
    main()
