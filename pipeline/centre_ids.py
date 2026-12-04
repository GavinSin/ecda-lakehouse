"""centre_key -> centre_id, from silver.centre_identity (written by the identity task).

Every code a centre has ever had maps to its one permanent centre_id, so joining any date's
rows on centre_key gives the id that date's code resolves to. Silver tables join with a LEFT
join and an expect_or_fail on centre_id: a missing id fails the update loudly instead of
an inner join silently dropping the rows.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(comment="centre_key -> permanent centre_id")
def centre_ids():
    return (spark.read.table("centre_identity")  # noqa: F821 - runtime global; read, never owned
            .select(F.col("code").alias("centre_key"), "centre_id"))
