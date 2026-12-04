"""silver.centre_daily: one row per centre per accepted date, from silver.stg_centre, with centre_id.

FAIL expectations repeat the row-level BLOCK gates. Task 2 already checked them before
the date was accepted (D9), so they should never fire: they are the second line of
defence if a gate and the staging write ever disagree.
"""

from pyspark import pipelines as dp


@dp.materialized_view(comment="Centres per accepted business_date (typed and conformed in Task 2)",
                      cluster_by=["business_date"])
@dp.expect_all_or_fail({
    "centre_key_usable": "centre_key IS NOT NULL",                      # gate centre_key_usable
    "provisional_flag_consistent": "is_provisional = (centre_code IS NULL)",
    "centre_id_resolved": "centre_id IS NOT NULL",                      # identity task ran (D24)
})
@dp.expect_all({
    "scheme_known": "scheme_code IS NOT NULL",                          # unmapped scheme -> no fee peer group
    # New, warn only (not production gates). Geocoding needs a real postal code; 000000 is a
    # placeholder OneMap can't place. Unnamed centres become blank /centre/null-<id> pages on the
    # site (73 active on 2026-10-27, all provisional with no fees).
    "postal_code_valid": "postal_code RLIKE '^[0-9]{6}$' AND postal_code <> '000000'",
    "centre_name_present": "centre_name IS NOT NULL AND trim(centre_name) NOT IN ('', 'na')",
})
def centre_daily():
    accepted = spark.read.table("accepted_dates")  # noqa: F821
    return (spark.read.table("stg_centre")  # noqa: F821
            .join(accepted, "business_date", "left_semi")
            .join(spark.read.table("centre_ids"), "centre_key", "left"))  # noqa: F821
