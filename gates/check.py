"""Last task: fail the run if this run blocked a date, or if the feed has gone stale.

Kept apart from the gates task on purpose. Serverless jobs retry a failed task on
their own, and a task with max_retries 0 cannot be deployed from a bundle (the zero
is dropped). When the gates task failed for a blocked date, its automatic retry
gated the NEXT batch, succeeded, and the run ended SUCCESS: no failure email
(seen 2026-12-03). This task only reads, so a retry fails again the same way.

  --run-start  the job run's start time ({{job.start_time.iso_datetime}}): a date
               counts as blocked "in this run" if it was marked FAILED after it.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from databricks.sdk.runtime import dbutils
from pyspark.sql import SparkSession

SGT = ZoneInfo("Asia/Singapore")


def newest_done_date(catalog: str) -> date | None:
    root = f"/Volumes/{catalog}/raw/ecda"
    dates = []
    for entry in dbutils.fs.ls(root):
        name = entry.name.rstrip("/")
        try:
            d = date.fromisoformat(name)
        except ValueError:
            continue
        if any(f.name == "_DONE" for f in dbutils.fs.ls(f"{root}/{name}")):
            dates.append(d)
    return max(dates) if dates else None


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="workspace")
    p.add_argument("--silver-schema", default="silver")
    p.add_argument("--run-start", required=True)
    p.add_argument("--max-feed-age-days", type=int, default=2)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    start = datetime.fromisoformat(a.run_start.replace("Z", "+00:00"))
    blocked = spark.sql(
        f"SELECT business_date, notes FROM {a.catalog}.{a.silver_schema}.snapshot "
        "WHERE status = 'FAILED' AND decided_at >= :start ORDER BY business_date",
        args={"start": start},
    ).collect()

    problems = [f"{r['business_date']} blocked: {r['notes']}" for r in blocked]
    newest = newest_done_date(a.catalog)
    today = datetime.now(SGT).date()
    if newest is None or today - newest > timedelta(days=a.max_feed_age_days):
        problems.append(f"feed stale: newest pushed date is {newest}, today is {today} "
                        "(check the VM push timer and its token)")

    for line in problems:
        print(line)
    if problems:
        raise RuntimeError(f"{len(problems)} problem(s); see silver.dq_check: " + " | ".join(problems))
    print("ok: no blocked dates in this run, feed is fresh")


if __name__ == "__main__":
    main()
