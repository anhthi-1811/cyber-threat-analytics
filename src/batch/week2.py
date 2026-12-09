"""Build a bounded BigFlow dev run: indexed Bronze -> Silver + quarantine.

The Arrow pass numbers physical source rows in batch order to match the replay
notebook's definition. Spark performs Bronze writes and Silver transformations.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

from src.streaming.contract import SOURCE_COLUMNS

RATE_COLUMNS = ("SRC_TO_DST_SECOND_BYTES", "DST_TO_SRC_SECOND_BYTES")
DEV_FILES = ("merged_part_0.parquet", "merged_part_10.parquet")


def add_source_row(source: Path, indexed: Path, rows_per_file: int | None, batch_size: int):
    """Stream source Parquet batches and persist an exact zero-based row index."""
    pf = pq.ParquetFile(source)
    schema = pf.schema_arrow
    rate_counts = {c: {"raw_null": 0, "nan": 0, "positive_inf": 0, "negative_inf": 0}
                   for c in RATE_COLUMNS}
    writer = None
    row_number = written = 0
    try:
        for batch in pf.iter_batches(batch_size=batch_size):
            if rows_per_file is not None and written >= rows_per_file:
                break
            if rows_per_file is not None and written + batch.num_rows > rows_per_file:
                batch = batch.slice(0, rows_per_file - written)
            for c in RATE_COLUMNS:
                values = batch.column(batch.schema.get_field_index(c))
                rate_counts[c]["raw_null"] += values.null_count
                if pa.types.is_floating(values.type):
                    rate_counts[c]["nan"] += int(pc.sum(pc.cast(pc.is_nan(values), pa.int64())).as_py() or 0)
                    rate_counts[c]["positive_inf"] += int(
                        pc.sum(pc.cast(pc.equal(values, float("inf")), pa.int64())).as_py() or 0
                    )
                    rate_counts[c]["negative_inf"] += int(
                        pc.sum(pc.cast(pc.equal(values, float("-inf")), pa.int64())).as_py() or 0
                    )
            indices = pa.array(range(row_number, row_number + batch.num_rows), type=pa.int64())
            table = pa.Table.from_batches([batch]).append_column("_source_row", indices)
            if writer is None:
                writer = pq.ParquetWriter(indexed, table.schema, compression="snappy")
            writer.write_table(table)
            row_number += batch.num_rows
            written += batch.num_rows
    finally:
        if writer is not None:
            writer.close()
    if written == 0:
        raise ValueError(f"No rows read from {source}")
    return {"path": source.name, "source_rows": pf.metadata.num_rows,
            "rows_indexed": written, "source_bytes": source.stat().st_size,
            "source_row_min": 0, "source_row_max": written - 1,
            "rate_input_value_counts": rate_counts,
            "schema_group": {
                c: ("bigint" if pa.types.is_integer(schema.field(c).type) else "double")
                for c in RATE_COLUMNS
            }}


def classify(frame, benign_label: int, attack_label: int):
    for name, dtype in SOURCE_COLUMNS:
        if dtype == "double":
            value = F.col(name).cast("double")
            frame = frame.withColumn(
                name, F.when(~F.isnan(value) & (F.abs(value) != float("inf")), value)
            )

    def invalid_range(name, low, high):
        value = F.col(name)
        return value.isNull() | ~value.between(low, high)

    conditions = {
        "missing_flow_start": F.col("FLOW_START_MILLISECONDS").isNull(),
        "missing_flow_end": F.col("FLOW_END_MILLISECONDS").isNull(),
        "flow_end_before_start": F.col("FLOW_END_MILLISECONDS") < F.col("FLOW_START_MILLISECONDS"),
        "label_out_of_domain": F.col("Label").isNull() | ~F.col("Label").isin(benign_label, attack_label),
        "attack_missing": F.col("Attack").isNull() | (F.trim("Attack") == ""),
        "port_out_of_range": invalid_range("L4_SRC_PORT", 0, 65535)
                             | invalid_range("L4_DST_PORT", 0, 65535),
        "protocol_out_of_range": invalid_range("PROTOCOL", 0, 255),
        "negative_bytes_or_pkts": F.least("IN_BYTES", "OUT_BYTES", "IN_PKTS", "OUT_PKTS") < 0,
    }
    reasons = F.array(*(F.when(cond, F.lit(reason)) for reason, cond in conditions.items()))
    return frame.withColumn("_error_reasons", F.filter(reasons, lambda x: x.isNotNull()))


def directory_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def build(spark, source_dir: Path, output_dir: Path, run_id: str,
          rows_per_file: int | None, batch_size: int, benign_label: int, attack_label: int):
    source_dir, output_dir = source_dir.resolve(), output_dir.resolve()
    try:
        source_label = source_dir.relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        source_label = str(source_dir)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("run_id may contain only letters, digits, underscore, and hyphen")
    if output_dir.name != f"run_id={run_id}":
        raise ValueError(f"Output must be scoped to run_id={run_id}: {output_dir}")
    if output_dir.exists():
        raise FileExistsError(f"Output already exists; reruns need a new run_id: {output_dir}")
    if output_dir.is_relative_to(source_dir) or source_dir.is_relative_to(output_dir):
        raise ValueError("Input and output directories must not overlap")
    sources = {}
    for name in DEV_FILES:
        hits = sorted(source_dir.rglob(name))
        if len(hits) != 1:
            raise ValueError(f"Expected exactly one {name} below {source_dir}, found {len(hits)}")
        sources[name] = hits[0]

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=f".{run_id}-", dir=output_dir.parent))
    indexed_dir = stage / "_indexed_input"
    indexed_dir.mkdir()
    started = time.perf_counter()
    file_info = []
    try:
        bronze_frames = []
        ingest_time = datetime.now(timezone.utc).isoformat()
        for name, source in sources.items():
            indexed_path = indexed_dir / name
            info = add_source_row(source, indexed_path, rows_per_file, batch_size)
            indexed = spark.read.parquet(indexed_path.as_uri())
            relative = source.relative_to(source_dir).as_posix()
            indexed = indexed.withColumn("_source_file", F.lit(relative)) \
                             .withColumn("_run_id", F.lit(run_id)) \
                             .withColumn("_ingest_ts_utc", F.lit(ingest_time))
            group = "rate_bigint" if info["schema_group"][RATE_COLUMNS[0]] == "bigint" else "rate_double"
            bronze_path = stage / "bronze" / f"schema_group={group}" / f"source_file={Path(name).stem}"
            indexed.write.mode("errorifexists").parquet(str(bronze_path))
            # Silver must consume the persisted Bronze layer, not the pre-write frame.
            bronze_readback = spark.read.parquet(str(bronze_path))
            bronze_frames.append((bronze_readback, info, relative, bronze_path))
            info["bronze_path"] = bronze_path.relative_to(stage).as_posix()
            info["bronze_rows"] = indexed.count()
            if info["bronze_rows"] != info["rows_indexed"]:
                raise RuntimeError(f"Bronze row count mismatch for {name}: {info}")
            file_info.append(info)

        bronze_seconds = time.perf_counter() - started
        silver_started = time.perf_counter()
        normalized = []
        for frame, info, relative, _ in bronze_frames:
            casts = [F.col(c).cast(t).alias(c) for c, t in SOURCE_COLUMNS]
            casts += [F.col("_source_file"), F.col("_source_row")]
            normalized.append(frame.select(*casts))
        combined = normalized[0].unionByName(normalized[1])
        checked = classify(combined, benign_label, attack_label).cache()
        valid = F.size("_error_reasons") == 0
        silver = checked.where(valid).drop("_error_reasons")
        quarantine = checked.where(~valid)
        silver_path, quarantine_path = stage / "silver", stage / "quarantine"
        silver.write.parquet(str(silver_path))
        quarantine.write.parquet(str(quarantine_path))
        counts = [r.asDict() for r in checked.groupBy("_source_file").agg(
            F.count("*").alias("bronze_rows"),
            F.count(F.when(valid, 1)).alias("silver_rows"),
            F.count(F.when(~valid, 1)).alias("quarantine_rows"),
        ).orderBy("_source_file").collect()]
        for row in counts:
            if row["bronze_rows"] != row["silver_rows"] + row["quarantine_rows"]:
                raise RuntimeError(f"Bronze != Silver + quarantine: {row}")
        reason_counts = [r.asDict() for r in quarantine.select(F.explode("_error_reasons").alias("reason"))
                         .groupBy("reason").count().orderBy("reason").collect()]
        null_counts = [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in RATE_COLUMNS]
        rate_nulls = checked.agg(*null_counts).first().asDict()
        silver_seconds = time.perf_counter() - silver_started
        manifest = {
            "dataset": "BigFlow-NIDS V2", "run_id": run_id,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "spark_version": spark.version, "timezone": "UTC",
            "source_root": source_label, "sample_rows_per_file": rows_per_file,
            "row_index_method": "PyArrow sequential iter_batches before filtering; zero-based per source file",
            "sources": file_info, "counts_by_source": counts,
            "bronze_rows": sum(x["bronze_rows"] for x in counts),
            "silver_rows": sum(x["silver_rows"] for x in counts),
            "quarantine_rows": sum(x["quarantine_rows"] for x in counts),
            "quarantine_reason_counts": reason_counts,
            "rate_input_value_counts_by_source": [
                {"path": x["path"], "counts": x["rate_input_value_counts"]} for x in file_info
            ],
            "rate_null_counts_after_normalization": rate_nulls,
            "timings_seconds": {"bronze_index_and_write": bronze_seconds, "silver_transform_and_write": silver_seconds,
                                "total_before_manifest": time.perf_counter() - started},
            "output_bytes": {"bronze": directory_bytes(stage / "bronze"),
                             "silver": directory_bytes(silver_path),
                             "quarantine": directory_bytes(quarantine_path)},
            "silver_schema": silver.schema.jsonValue(),
            "quarantine_schema": quarantine.schema.jsonValue(),
            "label_policy": {"benign": benign_label, "attack": attack_label},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        checked.unpersist()
        shutil.rmtree(indexed_dir)
        (stage / "_SUCCESS").touch()
        stage.rename(output_dir)
        print(json.dumps({"status": "ok", "output": str(output_dir), **manifest}, ensure_ascii=False))
    except Exception:
        if stage.exists():
            shutil.rmtree(stage)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw/bigflow"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--rows-per-file", type=int, default=None,
                        help="Dev cap; omit to process both representative files fully")
    parser.add_argument("--arrow-batch-size", type=int, default=20_000)
    parser.add_argument("--benign-label", type=int, default=0)
    parser.add_argument("--attack-label", type=int, default=1)
    a = parser.parse_args()
    if a.rows_per_file is not None and a.rows_per_file < 1:
        parser.error("--rows-per-file must be positive")
    if a.arrow_batch_size < 1 or a.benign_label == a.attack_label:
        parser.error("Use positive --arrow-batch-size and distinct label codes")
    spark = (SparkSession.builder.appName(f"BigFlow Batch {a.run_id}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        build(spark, a.input, a.output, a.run_id, a.rows_per_file, a.arrow_batch_size,
              a.benign_label, a.attack_label)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
