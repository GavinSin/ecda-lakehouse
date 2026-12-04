"""silver.vacancy_daily: vacancy status per centre, level and month slot, per accepted date.

This daily snapshot IS the vacancy history (D25): "unchanged since" comes from comparing
each accepted date with the previous one, not from an SCD2 table.
"""

from pyspark import pipelines as dp


@dp.materialized_view(comment="Vacancy cells (6 levels x 7 month slots) per accepted business_date",
                      cluster_by=["business_date"])
@dp.expect_all_or_fail({
    "centre_key_present": "centre_key IS NOT NULL",
    "centre_id_resolved": "centre_id IS NOT NULL",
    # gate vacancy_vocabulary; values from VACANCY_MAP in gates/ecda_config.py
    "vacancy_status_known": "status_code IN ('AVAILABLE', 'LIMITED', 'FULL', 'NOT_APPLICABLE')",
    "slot_in_range": "slot_index BETWEEN 1 AND 7",
})
def vacancy_daily():
    accepted = spark.read.table("accepted_dates")  # noqa: F821
    return (spark.read.table("stg_vacancy")  # noqa: F821
            .join(accepted, "business_date", "left_semi")
            .join(spark.read.table("centre_ids"), "centre_key", "left"))  # noqa: F821
