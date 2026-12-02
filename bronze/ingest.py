"""Task 1, bronze: load raw ECDA snapshots from the volume into Delta with Auto Loader.

Input (written by vm/push.sh):  /Volumes/<catalog>/raw/ecda/<YYYY-MM-DD>/<dataset>.csv.gz
Output:                         <catalog>.bronze.<dataset>_raw, one table per dataset

Bronze keeps every source column as a string (decision D7), so type problems
surface in silver where the gates can see them, and adds lineage columns:
  _business_date  the date folder the file came from
  _source_file    full path of the file
  _file_modified  when the file landed in the volume
  _ingested_at    when this run loaded it
  _row_id         rises with the row's position in its file (tie-breaker for silver)
  _rescued_data   added by Auto Loader: values that did not fit the schema (malformed rows)

Run it again and nothing is loaded twice: the checkpoint records which files
are done. Pass --full-refresh to drop the tables and checkpoints and reload
everything (step 10 of the plan: prove the reload gives the same counts).
"""

import argparse

from databricks.sdk.runtime import dbutils
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATASETS = ("centres", "services", "incidental")


def ingest(spark: SparkSession, catalog: str, dataset: str) -> int:
    source = f"/Volumes/{catalog}/raw/ecda"
    checkpoint = f"/Volumes/{catalog}/raw/checkpoints/bronze/{dataset}"
    table = f"{catalog}.bronze.{dataset}_raw"

    stream = (
        spark.readStream.format("cloudFiles")  # "cloudFiles" = Auto Loader
        .option("cloudFiles.format", "csv")
        # Where Auto Loader stores the schema it inferred, so every run uses the same one.
        .option("cloudFiles.schemaLocation", f"{checkpoint}/_schema")
        # CSV columns stay strings (D7). This is the default for CSV; set here to be explicit.
        .option("cloudFiles.inferColumnTypes", "false")
        # A new column in the source fails this run once, then the retry (max_retries: 1
        # in the job) continues with the column added. The schema gate in Task 2 flags it.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("header", "true")
        # The files quote with doubled quotes (""), not backslashes; Spark's default
        # escape is a backslash, which would split those fields wrongly.
        .option("escape", '"')
        # A quoted field may contain a line break. Cheap at ~1 MB a day.
        .option("multiLine", "true")
        # The glob picks this dataset in every date folder and skips the _DONE markers.
        # .gz is decompressed automatically from the file extension.
        .load(f"{source}/*/{dataset}.csv.gz")
        .select(
            "*",
            F.to_date(
                F.regexp_extract("_metadata.file_path", r"/(\d{4}-\d{2}-\d{2})/[^/]+$", 1)
            ).alias("_business_date"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )

    def append_batch(batch, batch_id: int) -> None:
        # _row_id keeps each row's order within its file. Production breaks ties in
        # the duplicate-programme rule by file order (a stable sort), so silver needs
        # it for exact parity. A gzip file is read whole by one task, in order, so
        # monotonically_increasing_id rises with the line number inside each file.
        # It is only comparable within one _source_file.
        (
            batch.withColumn("_row_id", F.monotonically_increasing_id())
            .write.mode("append")
            # txnAppId + txnVersion make a retried micro-batch a no-op instead of a
            # duplicate append: foreachBatch alone is at-least-once.
            .option("txnAppId", f"bronze_{dataset}")
            .option("txnVersion", batch_id)
            .saveAsTable(table)
        )

    (
        stream.writeStream
        # The checkpoint is what makes reruns safe: files already loaded are skipped.
        .option("checkpointLocation", checkpoint)
        # Process every new file, then stop. Batch cost, streaming bookkeeping.
        .trigger(availableNow=True)
        .foreachBatch(append_batch)
        .start()
        .awaitTermination()
    )
    return spark.table(table).count()


def full_refresh(spark: SparkSession, catalog: str) -> None:
    for dataset in DATASETS:
        spark.sql(f"DROP TABLE IF EXISTS {catalog}.bronze.{dataset}_raw")
        dbutils.fs.rm(f"/Volumes/{catalog}/raw/checkpoints/bronze/{dataset}", recurse=True)
        print(f"full refresh: dropped {dataset}_raw and its checkpoint")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--full-refresh", action="store_true")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    if args.full_refresh:
        full_refresh(spark, args.catalog)

    for dataset in DATASETS:
        rows = ingest(spark, args.catalog, dataset)
        dates = spark.table(f"{args.catalog}.bronze.{dataset}_raw").select("_business_date").distinct().count()
        print(f"{dataset}_raw: {rows} rows across {dates} dates")


if __name__ == "__main__":
    main()
