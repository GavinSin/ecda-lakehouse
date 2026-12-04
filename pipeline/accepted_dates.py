"""The dates silver may use: accepted by Task 2 (GATED, later PASSED) AND resolved by identity.

Task 2 writes a date's staging rows before it marks the date GATED, so a crash in between
leaves rows for a date that was never accepted. The identity task records a date in
identity_log only after its codes have centre_ids, so a date it hasn't reached yet (say it
failed part-way through a batch) would join to no centre_id. Either way the date is left
out until it is complete. A FAILED date never has staging rows, but it is excluded too.

Bare table names (snapshot, stg_*, centre_identity, identity_log) resolve in the pipeline's
catalog and schema. They are read, never defined here: the pipeline must not own
centre_identity, or a refresh would rebuild it and lose the identity history.
"""

from pyspark import pipelines as dp


@dp.temporary_view(comment="business_date values accepted by Task 2 and resolved by identity")
def accepted_dates():
    resolved = spark.read.table("identity_log").select("business_date")  # noqa: F821 - runtime global
    return (spark.read.table("snapshot")  # noqa: F821
            .where("status IN ('GATED', 'PASSED')")
            .select("business_date")
            .join(resolved, "business_date", "left_semi"))
