"""silver.fee_daily: every fee row of every accepted date, with its implausible-fee flags.

This daily snapshot IS the fee history (D25): fee changes and validity ranges are derived
from it with window queries, not kept in an SCD2 table.

FAIL expectations repeat the row-level BLOCK gates (Task 2 checked them first, D9).
WARN expectations count production's FEE_IMPLAUSIBLE flags and the WARN gates per update
(pipeline event log); no row is dropped, as in production. The flagged rows themselves
are listed in silver.quarantine.
"""

from pyspark import pipelines as dp


@dp.materialized_view(comment="Fee rows per accepted business_date, with implausible-fee flags",
                      cluster_by=["business_date"])
@dp.expect_all_or_fail({
    "fee_level_code_not_null": "level_code IS NOT NULL",                # gate fee_level_code_not_null
    "fee_citizenship_code_not_null": "citizenship_code IS NOT NULL",    # gate fee_citizenship_code_not_null
    "fee_service_type_code_not_null": "service_type_code IS NOT NULL",  # gate fee_service_type_code_not_null
    "fee_non_negative": "published_fee IS NULL OR published_fee >= 0",  # gate fee_non_negative (NaN not counted)
    "centre_id_resolved": "centre_id IS NOT NULL",                      # identity task ran (D24)
})
@dp.expect_all({
    "fee_plausible_max": "published_fee IS NULL OR published_fee < 10000",  # gate fee_plausible_max (WARN)
    "core_service_known": "fee_class = 'NON_CORE' OR service_type_code IN "
                          "('FULL_DAY', 'HALF_DAY_AM', 'HALF_DAY_PM', 'EMERGENCY')",  # core_service_vocabulary
    "not_remarks_confession": "NOT flag_remarks_confession",
    "not_half_day_exceeds_full_day": "NOT flag_half_day_exceeds_full_day",
    "not_outlier_vs_peers": "NOT flag_outlier_vs_peers",
})
def fee_daily():
    return (spark.read.table("fee_flagged")  # noqa: F821
            .drop("scheme_code", "full_day_fee", "peer_median"))
