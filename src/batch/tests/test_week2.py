"""Small Spark integration coverage for the persisted Bronze -> Silver path."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
from pyspark.sql import SparkSession

from src.batch.week2 import build
from src.streaming.contract import SOURCE_COLUMNS

RATE_COLUMNS = {"SRC_TO_DST_SECOND_BYTES", "DST_TO_SRC_SECOND_BYTES"}


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("cta-batch-week2-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def _arrow_schema(rate_type):
    types = {"long": pa.int64(), "double": pa.float64(), "string": pa.string()}
    return pa.schema([
        (name, rate_type if name in RATE_COLUMNS else types[dtype])
        for name, dtype in SOURCE_COLUMNS
    ])


def _row(**updates):
    row = {name: None for name, _ in SOURCE_COLUMNS}
    row.update(
        {
            "FLOW_START_MILLISECONDS": 1_556_000_000_000,
            "FLOW_END_MILLISECONDS": 1_556_000_000_001,
            "IPV4_SRC_ADDR": "192.0.2.1",
            "L4_SRC_PORT": 12345,
            "IPV4_DST_ADDR": "198.51.100.2",
            "L4_DST_PORT": 443,
            "PROTOCOL": 6,
            "L7_PROTO": 0.0,
            "IN_BYTES": 100,
            "IN_PKTS": 1,
            "OUT_BYTES": 200,
            "OUT_PKTS": 1,
            "TCP_FLAGS": 16,
            "CLIENT_TCP_FLAGS": 16,
            "SERVER_TCP_FLAGS": 16,
            "FLOW_DURATION_MILLISECONDS": 1,
            "DURATION_IN": 1,
            "DURATION_OUT": 1,
            "SRC_TO_DST_SECOND_BYTES": 10.0,
            "DST_TO_SRC_SECOND_BYTES": 20.0,
            "Label": 0,
            "Attack": "Benign",
        }
    )
    row.update(updates)
    return row


def _write_source(path: Path, rate_type, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [dict(row) for row in rows]
    if pa.types.is_integer(rate_type):
        for row in rows:
            for name in RATE_COLUMNS:
                if row[name] is not None:
                    row[name] = int(row[name])
    pq.write_table(pa.Table.from_pylist(rows, schema=_arrow_schema(rate_type)), path)


def test_build_persists_bronze_silver_and_quarantine(spark, tmp_path):
    source = tmp_path / "raw"
    _write_source(
        source / "merged_part_0.parquet",
        pa.int64(),
        [_row(), _row(L4_DST_PORT=65536, IN_BYTES=-1)],
    )
    _write_source(
        source / "merged_part_10.parquet",
        pa.float64(),
        [
            _row(SRC_TO_DST_SECOND_BYTES=float("inf"),
                 DST_TO_SRC_SECOND_BYTES=float("inf")),
            _row(L4_DST_PORT=65536, IN_BYTES=-1),
        ],
    )
    output = tmp_path / "runs" / "run_id=integration-test"

    build(spark, source, output, "integration-test", None, 1, 0, 1)

    manifest = json.loads((output / "manifest.json").read_text())
    assert (output / "_SUCCESS").is_file()
    assert manifest["bronze_rows"] == 4
    assert manifest["silver_rows"] == 2
    assert manifest["quarantine_rows"] == 2
    assert manifest["rate_null_counts_after_normalization"] == {
        "SRC_TO_DST_SECOND_BYTES": 1,
        "DST_TO_SRC_SECOND_BYTES": 1,
    }

    bronze = spark.read.parquet(str(output / "bronze"))
    silver = spark.read.parquet(str(output / "silver"))
    quarantine = spark.read.parquet(str(output / "quarantine"))
    assert bronze.count() == 4
    assert silver.count() == 2
    assert quarantine.count() == 2
    assert silver.schema["SRC_TO_DST_SECOND_BYTES"].dataType.simpleString() == "double"
    assert silver.schema["DST_TO_SRC_SECOND_BYTES"].dataType.simpleString() == "double"
    assert silver.filter("SRC_TO_DST_SECOND_BYTES IS NULL").count() == 1
    assert silver.filter("DST_TO_SRC_SECOND_BYTES IS NULL").count() == 1
    assert silver.select("_source_file", "_source_row").distinct().count() == 2

    reasons = {
        reason
        for row in quarantine.select("_error_reasons").collect()
        for reason in row["_error_reasons"]
    }
    assert reasons == {"port_out_of_range", "negative_bytes_or_pkts"}
    assert bronze.count() == silver.count() + quarantine.count()
