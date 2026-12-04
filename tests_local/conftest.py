"""One local Spark session for tests_local (no Databricks, no quota).

With delta-spark installed, the session has Delta Lake (needed for MERGE INTO in the
identity tests). Without it, a plain session runs the pipeline tests and the Delta tests
are skipped. Delta needs Spark to write files, which on Windows requires Hadoop's
winutils.exe, so run the full suite in WSL/Linux:

  uv run --no-project --python 3.12 --with "pyspark==4.0.*" --with "delta-spark==4.0.*" \
      --with pytest pytest tests_local -q
"""

from __future__ import annotations

import os
import sys
import tempfile

import pytest

try:
    import delta  # noqa: F401
    HAS_DELTA = True
except ImportError:
    HAS_DELTA = False


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.master("local[1]").appName("tests_local")
         .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
         .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="tests_local_wh_")))
    if HAS_DELTA:
        from delta import configure_spark_with_delta_pip
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
              # Databricks makes every table Delta by default; local Spark would make Parquet.
              .config("spark.sql.sources.default", "delta"))
        b = configure_spark_with_delta_pip(b)
    session = b.getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def has_delta():
    return HAS_DELTA
